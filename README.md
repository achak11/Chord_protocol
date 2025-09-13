# Chord Protocol Simulation in Erlang

COP5615 - Distributed Operating Systems Principles Project 3

This project implements the **Chord Distributed Hash Table (DHT)** as described in the MIT Chord paper, using Erlang’s Actor Model. Each node is an Erlang process with a hashed identifier, maintaining a finger table and participating in consistent hashing. Nodes stabilize periodically and handle key lookups. The system measures average hop count over many routed messages.

---

# What the code does
This project is a simulation of the Chord Distributed Hash Table (DHT) in Erlang. It spins up many Erlang processes, maps each one to an identifier on a ring using SHA-256, and has them maintain finger tables, stabilize periodically, and route random messages across the ring. The server process collects hop counts so you can compute average routing cost. The provided report also documents how the identifier space was picked and what results were observed for different network sizes.

---

## Team Members

- Anurag Chakraborty
- Jigar Patel  

---

## Contents

- Flow of Program  
- Prerequisites  
- Implementation  
- Instructions  
- Example  
- What is Working  
- Largest Network Tested  
- Example run  
- Conclusion  

---

## Flow of Program

The simulator takes **two arguments**:  

1. Number of nodes  
2. Number of requests per node  

Nodes are spawned, assigned IDs using SHA-256 hashing of their Erlang PIDs, and joined into a Chord ring. After a short stabilization period, each node issues lookup requests, which are routed via the finger tables. The server aggregates hop counts and computes the average.  

---

## Prerequisites

- Erlang/OTP 21 or later (tested on 21, 22, 23).  
- `crypto` application enabled (for SHA-256).  

---

## Implementation

- **Node IDs**: Generated as `sha256(pid) mod 2^M`, where `M` is chosen so that `2^M >= N * 10`. This reduces collisions and ensures a sufficiently large identifier space.  
- **Finger Tables**: Each node keeps track of `m` successors. Entry `i` is `(n + 2^(i-1)) mod 2^M`.  
- **Chord Operations**:  
  - `find_successor`  
  - `closest_preceding_node`  
  - `stabilize`  
  - `fix_finger`  
  - `check_predecessor`  
- **Server**: Listens for completed lookups, counts hops, and reports the average.  

---

## Instructions

To run the app:

```
$ cd Project3
$ erl
1> c(chord).
{ok,chord}
2> chord:start(NumNodes, NumRequests).
```

## Example
```2> chord:start(50, 5).```

The program waits ~10 seconds for stabilization, then each node issues its requests. When all traffic completes or times out, the server prints:

Average hops = ```<value>```

## What is Working

- Nodes join dynamically, using consistent hashing to determine IDs.

- Each node maintains its finger table, successor, and predecessor.

- Periodic stabilization and finger fixing keep the ring consistent.

- Lookup requests are routed correctly, with hop counts tracked.

- The server prints the average hop count at the end.

## Largest Network Tested

The largest stable network tested: 15000 nodes, each with 10 requests.

## Example run

Number of nodes: 15000
Number of requests per node: 10
Average hops ≈ 14.37 ≈ 14

## Conclusion

This matches the expected O(log N) behavior for Chord.