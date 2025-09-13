-module(chord).
-define(NODE_MULTIPLER, 10).
-define(PREDECESSOR_CHECK_TIMEOUT, 1000).
-define(SERVER_TIMEOUT, 20000).
-export([start/2, peer_entry/4, check_presence/5]).


round_nodes(Nodes, I) ->
    RoundedNumNodes = trunc(math:pow(2, I)),
    if
        RoundedNumNodes >= Nodes ->
            I;
        true ->
            round_nodes(Nodes, I + 1)
    end.

pid_to_node_num(Pid, M) ->
    <<Integer: 256>> = crypto:hash(sha256, pid_to_list(Pid)),
    (Integer rem (trunc(math:pow(2, M)) - 1)) + 1.


start(NumNodes, NumRequests) ->
    
    M = round_nodes(NumNodes * ?NODE_MULTIPLER, 1),
    io:format("[Server] Preparing Sim for ~w (~w) with ~w requests ~p\n", [NumNodes, trunc(math:pow(2, M)), NumRequests, self()]),
    register(server, self()),
    
    Pid = spawn(chord, peer_entry, [1, M, NumRequests, 0]),
    Pid2 = spawn(chord, peer_entry, [2, M, NumRequests, Pid]),
    Pid ! Pid2,
    monitor(process, Pid),
    monitor(process, Pid2),

    StartNode = [{Pid, pid_to_node_num(Pid, M)}, {Pid2, pid_to_node_num(Pid2, M)}],

    Nodes = spawn_nodes(StartNode, M, NumNodes-2, NumRequests),
    % Wait for finger tables to be fixed
    timer:sleep(10000),
    io:format("[Server] Sending Start to ~w ~p\n", [lists:nth(1, Nodes), Nodes]),
    Pid2 ! start,
    lists:foreach(fun(Elem) -> element(1, Elem) ! start end, Nodes),
    listen(NumNodes, NumRequests, Nodes, M, 0, false).

listen(NumNodes, NumRequests, Nodes, M, TotalHops, Stop) ->
    case Stop of
        true ->
            AverageHops = TotalHops / (NumNodes * NumRequests),
            io:format("[Server] All nodes seem to be dead. Total Hops ~w, Average Hops ~w\n", [TotalHops, AverageHops]),
            AverageHops;
        _Any ->
            receive
                {FromIdentifier, FromPid, Hops} ->
                    io:format("[Server] Received ~w Hops from ~w (~w) Total Hops at ~w\n", [Hops, FromIdentifier, FromPid, TotalHops]),
                    listen(NumNodes, NumRequests, Nodes, M, TotalHops + Hops, Stop);
                {'DOWN', _, process, Pid, Reason} ->
                    io:format("[Server] Received Death of  ~w (~w), reason ~p\n", [Pid, pid_to_node_num(Pid, M), Reason]),
                    listen(NumNodes, NumRequests, Nodes, M, TotalHops, Stop)
            after ?SERVER_TIMEOUT ->
                    listen(NumNodes, NumRequests, Nodes, M, TotalHops, true)
            end

    end.

spawn_nodes(AlreadyCreatedNodes, M, NumNodes, NumRequests) ->
    if
        NumNodes =< 0 ->
            ToReturnList = AlreadyCreatedNodes;
        true ->
            timer:sleep(100),
            Pid = spawn(chord, peer_entry, [false, M, NumRequests, element(1, lists:nth(rand:uniform(length(AlreadyCreatedNodes)), AlreadyCreatedNodes))]),
            Identifier = pid_to_node_num(Pid, M),
            case lists:keymember(Identifier, 2, AlreadyCreatedNodes) of
                true ->
                    io:format("[Server] Collision in ~w and ~p\n", [Identifier, AlreadyCreatedNodes]),
                    Pid ! collision,
                    
                    ToReturnList = spawn_nodes(AlreadyCreatedNodes, M, NumNodes, NumRequests);
                false ->
                    monitor(process, Pid),
                    Pid ! no_collision,
                    NewAlreadyCreatedNodes = AlreadyCreatedNodes ++ [{Pid, Identifier}],
                    ToReturnList = spawn_nodes(NewAlreadyCreatedNodes, M, NumNodes - 1, NumRequests)
            end
    end,
    ToReturnList.
peer_entry(IsFirst, M, NumRequests, NodeInRing) ->
    Identifier = pid_to_node_num(self(), M),
    io:format("[~p] Hello World! Process Id ~p, am I first? ~p, I am going to joining through ~p\n", [Identifier, self(), IsFirst, NodeInRing]),
    case IsFirst of
        1 ->
            SuccPid = receive
                SuccessorPid ->
                    SuccessorPid
                end,
            timer:sleep(10),
            FingerTable = lists:duplicate(M, {SuccPid, pid_to_node_num(SuccPid, M)}),
            peer(Identifier, {SuccPid, pid_to_node_num(SuccPid, M)}, {SuccPid, pid_to_node_num(SuccPid, M)}, FingerTable, 0, M, 0, NumRequests, false);
        2 ->
            SuccessorIdentifier = pid_to_node_num(NodeInRing, M),
            io:format("[~w] I am using Successor ~w \n", [Identifier, SuccessorIdentifier]),
            InitialTable = lists:duplicate(M, {NodeInRing, SuccessorIdentifier}),
            peer(Identifier, {NodeInRing, SuccessorIdentifier}, {NodeInRing, SuccessorIdentifier}, InitialTable, 0, M, 0, NumRequests, false);
        false ->
            receive
                collision ->
                    ok;
                no_collision ->
                    NodeInRing ! {find_successor, self(), Identifier},
                    receive
                        { find_successor_response, {SuccessorNode, SuccessorIdentifier}} ->
                            InitialTable = lists:duplicate(M, {SuccessorNode, SuccessorIdentifier}),
                            {FingerTable, Next} = fix_finger(Identifier, {SuccessorNode, SuccessorIdentifier}, InitialTable, 0, M),
                            peer(Identifier, undefined, {SuccessorNode, SuccessorIdentifier}, FingerTable, Next, M, 0, NumRequests, false)
                    end
            end
    end.

find_successor(Identifier, Successor, FingerTable, M) ->
    SelfIdentifier = pid_to_node_num(self(), M),
    Check = check_presence(Identifier, SelfIdentifier, element(2, Successor), M, true),
    if
        Check->
            Successor;
        true ->
            {NodePid, NodeIdentifier} = closest_preceding_node(Identifier, Successor, FingerTable, 1, M, false),
            if
                NodeIdentifier == SelfIdentifier ->
                    Successor;
                true ->
                    NodePid ! {find_successor, self(), Identifier},
                    receive
                        {find_successor_response, FoundSuccessor} ->
                            % io:format("[~w] Response to find successor for Iden ~w is ~w\n", [SelfIdentifier, Identifier, FoundSuccessor]),
                            FoundSuccessor
                    end
            end
        
    end.


closest_preceding_node(Identifier, Successor, FingerTable, Iter, M, AddPower) ->
    NodeIdentifier = pid_to_node_num(self(), M),
    if
        Iter > M ->
            lists:nth(M, FingerTable);
        true ->
            if
                Identifier < NodeIdentifier ->
                    NewIdentifier = Identifier + trunc(math:pow(2, M));
                true ->
                    NewIdentifier = Identifier
            end,
            if
                Iter == 1 ->
                    {_, IdentifierFromFingerAbove} = {self(), NodeIdentifier};
                true ->
                    {_, IdentifierFromFingerAbove} = lists:nth(Iter, FingerTable)
            end,
            

            {_, IdentifierFromFinger} = lists:nth(Iter, FingerTable),
            if
                IdentifierFromFingerAbove>IdentifierFromFinger ->
                    NewAddPower = true;
                true ->
                    NewAddPower = AddPower
            end,
            case NewAddPower of
                true ->
                    NewIdentifierFromFinger = IdentifierFromFinger + trunc(math:pow(2, M));
                false ->
                    NewIdentifierFromFinger = IdentifierFromFinger
            end,
            Check = NewIdentifier < NewIdentifierFromFinger,
            Output = if
                Check ->
                    if
                        Iter == 1 ->
                            {self(), NodeIdentifier};
                        true ->
                            lists:nth(Iter - 1, FingerTable)
                    end;
                true ->
                    closest_preceding_node(Identifier, Successor, FingerTable, Iter + 1, M, NewAddPower)
            end,
            Output
    end.

stabilize(Successor, M) ->
    SelfNode = self(),
    SelfIdentifier = pid_to_node_num(SelfNode, M),
    {SuccessorNode, SuccessorIdentifier} = Successor,
    SuccessorNode ! {get_predecessor, SelfNode},
    receive
        {predecessor, Predecessor} ->
            {_, SuccPredIdentifier} = Predecessor,
            Check = check_presence(SuccPredIdentifier, SelfIdentifier, SuccessorIdentifier, M, false),
            if
                SuccPredIdentifier == SelfIdentifier ->
                    NewSuccessor = Successor;
                Check == true ->
                    NewSuccessor = Predecessor;
                true ->
                    NewSuccessor = Successor
            end,
            element(1, NewSuccessor) ! {notify, {SelfNode, SelfIdentifier}},
            NewSuccessor
        after 1 ->
            Successor
    end.
    

check_predecessor(Predecessor) ->
    case Predecessor of
        undefined ->
            undefined;
        _Any ->
            element(1, Predecessor) ! ping,
            Return = receive
                pong ->
                    Predecessor
            after ?PREDECESSOR_CHECK_TIMEOUT ->
                undefined
            end,
            Return
    end.

fix_finger(Identifier, Successor, FingerTable, Next, M) ->
    NextInc = Next + 1,
    NewNext = if
        NextInc > M ->
            1;
        true ->
            NextInc
    end,
    ToFindSuccessor = Identifier + trunc(math:pow(2, NewNext - 1)),
    Power = trunc(math:pow(2, M)),
    if
        Power < ToFindSuccessor ->
            NewToFindSuccessor = ToFindSuccessor rem trunc(math:pow(2, M));
        true ->
            NewToFindSuccessor = ToFindSuccessor
    end,
    NewSuccessor = find_successor(NewToFindSuccessor, Successor, FingerTable, M),
    
    {lists:sublist(FingerTable, NewNext-1) ++ [NewSuccessor] ++ lists:sublist(FingerTable, NewNext+1, M), NewNext}.


check_presence(Elem, Start, End, M, ToExcludeEnd) ->
    if
        Start == End andalso Start== Elem ->
            true;
        true ->
            NewStart = lists:min([Start, End]),
            case ToExcludeEnd of
                true ->
                    Max = trunc(math:pow(2, M)),
                    if
                        NewStart == Start ->
                            if 
                                Elem>= Start andalso Elem<End ->
                                    true;
                                true ->
                                    false
                            end;
                        true ->
                            Max = trunc(math:pow(2, M)),
                            if 
                                Elem>= Start andalso Elem=<Max ->
                                    true;
                                Elem>= 1 andalso Elem<End ->
                                    true;
                                true ->
                                    false
                            end
                    end;
                false ->
                    if
                        NewStart == Start ->
                            if 
                                Elem>= Start andalso Elem=<End ->
                                    true;
                                true ->
                                    false
                            end;
                        true ->
                            Max = trunc(math:pow(2, M)),
                            if 
                                Elem>= Start andalso Elem=<Max ->
                                    true;
                                Elem>= 1 andalso Elem=<End ->
                                    true;
                                true ->
                                    false
                            end
                    end
                            
            end
    end.

peer(SelfIdentifier, Predecessor, Successor, FingerTable, Next, M, RequestCount, NumRequests, CanSendMessage) ->
    % io:format("[~w] Pred ~w Successor ~w FingerTable (ProcessId, NodeIdentifier) ~p\n", [SelfIdentifier, Predecessor, Successor, FingerTable]),
    receive
        start ->
            % io:format("[~w] Received Start from Server\n", [SelfIdentifier]),
            peer(SelfIdentifier, Predecessor, Successor, FingerTable, Next, M, RequestCount, NumRequests, true);
        {find_successor, RequesterPid, Identifier} ->
            % io:format("[~w] Find Successor receieved ~p from ~p \n", [SelfIdentifier, Identifier, RequesterPid]),
            FoundSuccessor = find_successor(Identifier, Successor, FingerTable, M),
            RequesterPid ! {find_successor_response, FoundSuccessor},
            peer(SelfIdentifier, Predecessor, Successor, FingerTable, Next, M, RequestCount, NumRequests, CanSendMessage);
        {get_predecessor, RequesterPid} ->
            % io:format("[~w] Get Predecessor receieved from ~p \n", [SelfIdentifier, RequesterPid]),
            RequesterPid ! {predecessor, Predecessor},
            peer(SelfIdentifier, Predecessor, Successor, FingerTable, Next, M, RequestCount, NumRequests, CanSendMessage);
        {notify, {NodePid, NodeIdentifier}} ->
            % io:format("[~w] Got Notify from ~p \n", [SelfIdentifier, {NodePid, NodeIdentifier}]),
            case Predecessor of
                undefined ->
                    NewPredecessor = {NodePid, NodeIdentifier};
                _Any ->
                    Check = check_presence(NodeIdentifier, element(2, Predecessor), SelfIdentifier, M, false),
                    if
                        Check ->
                            % io:format("[~w] Changing predecessor to ~w\n", [SelfIdentifier, NodeIdentifier]),
                            NewPredecessor = {NodePid, NodeIdentifier};
                        true ->
                            
                            NewPredecessor = Predecessor
                    end
            end,
            peer(SelfIdentifier, NewPredecessor, Successor, FingerTable, Next, M, RequestCount, NumRequests, CanSendMessage);
        {message, DestinationIdentifier, Hops} ->
            Check1 = check_presence(DestinationIdentifier, SelfIdentifier, element(2, Successor), M, true),
            
            Check2 = check_presence(DestinationIdentifier, Predecessor, SelfIdentifier, M, true),
            if
                DestinationIdentifier == SelfIdentifier ->
                    io:format("[~w] Message Received with Hops ~w, logging to server\n", [SelfIdentifier, Hops]),
                    server ! {SelfIdentifier, self(), Hops};
                Check2 == true ->
                    io:format("[~w] Message Received with Hops ~w, logging to server\n", [SelfIdentifier, Hops]),
                    server ! {SelfIdentifier, self(), Hops};
                Check1 == true ->
                    io:format("[~w] Message Received with Hops ~w, logging to server\n", [SelfIdentifier, Hops]),
                    server ! {SelfIdentifier, self(), Hops+ 1};
                true ->
                    {NextHopPid, NextHopeIdentifier} = closest_preceding_node(DestinationIdentifier, Successor, FingerTable, 1, M, false),
                    if
                        NextHopeIdentifier == SelfIdentifier ->
                            server ! {SelfIdentifier, self(), Hops};
                        true ->
                            % io:format("[~w] Routing incoming message to ~w. Hops at ~w\n", [SelfIdentifier, pid_to_node_num(NextHopPid, M), Hops]),
                            NextHopPid ! {message, DestinationIdentifier, Hops+1}
                    end
            end,
            peer(SelfIdentifier, Predecessor, Successor, FingerTable, Next, M, RequestCount, NumRequests, true)
    after 1000 ->
        NewSuccessor = stabilize(Successor, M),
        {NewFingerTable, NewNext} = fix_finger(SelfIdentifier, NewSuccessor, FingerTable, Next, M),
        case CanSendMessage of
            true ->
                if 
                    RequestCount > NumRequests ->
                        % io:format("[~w] I am done with messages\n", [SelfIdentifier]),
                        peer(SelfIdentifier, Predecessor, NewSuccessor, NewFingerTable, NewNext, M, RequestCount + 1, NumRequests, CanSendMessage);
                    true ->
                        SendTo = rand:uniform(trunc(math:pow(2, M))),
                        {NextHopPid, _} = closest_preceding_node(SendTo, NewSuccessor, NewFingerTable, 1, M, false),
                        % io:format("[~w] Sending Message to ~w with Pid ~w for SendTo ~w\n", [SelfIdentifier, NextHopeIdentifier, NextHopPid, SendTo]),
                        NextHopPid ! {message, SendTo, 0},
                        peer(SelfIdentifier, Predecessor, NewSuccessor, NewFingerTable, NewNext, M, RequestCount + 1, NumRequests, CanSendMessage)
                end;
            false ->
                % io:format("[~w] Can't send messages yet\n", [SelfIdentifier]),
                peer(SelfIdentifier, Predecessor, NewSuccessor, NewFingerTable, NewNext, M, RequestCount, NumRequests, CanSendMessage)
                
        end,
        NewPredecessor = check_predecessor(Predecessor),
        peer(SelfIdentifier, NewPredecessor, Successor, FingerTable, Next, M, RequestCount, NumRequests, true)
    end.