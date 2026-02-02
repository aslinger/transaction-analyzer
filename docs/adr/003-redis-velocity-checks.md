# 3. Redis Lua Scripting for Atomic Velocity Checks

![ADR-003](https://img.shields.io/badge/ADR--003-Architecture-gray?style=flat-square)
![Status](https://img.shields.io/badge/Status-Accepted-2ea44f?style=flat-square)
![Date](https://img.shields.io/badge/Date-2025--08--10-blue?style=flat-square)
![Impact](https://img.shields.io/badge/Impact-Medium-yellow?style=flat-square)

| Context | Details |
| :--- | :--- |
| **Author** | John Aslinger |
| **Scope** | Velocity Rules Engine |
| **Driver** | Atomic Counters at Scale |

## Context
A core requirement of the fraud engine is "Velocity Checking"—rejecting transactions if a user exceeds $N$ attempts within a sliding time window (e.g., "Max 5 tx per minute").

At **100k TPS**, the standard "Read-Modify-Write" pattern (get count, increment, save) is non-viable for two reasons:
1.  **Race Conditions:** Multiple concurrent transactions for the same user will read the same initial value, leading to under-counting.
2.  **Network Latency:** Performing multiple round-trips (RTT) to the cache adds unacceptable latency to the critical path.

We evaluated distributed locking (Redlock) vs. Atomic increments.

## Decision
We will use **server-side Lua Scripting** on Redis to execute velocity checks.

All velocity logic (check window, increment count, set expiry, return verdict) will be encapsulated in a single Lua script executed via the `EVALSHA` command.

## Consequences

### Positive
* **Atomicity:** Redis guarantees that Lua scripts execute atomically. No other commands can run while the script is executing, eliminating race conditions without the need for distributed locks.
* **Performance:** Reduces network overhead to exactly **1 RTT** (Round Trip Time). The application sends the keys/args, and Redis returns the final "Pass/Block" boolean.
* **Simplicity:** The complexity of the sliding window logic resides in the cache layer, keeping the Java service stateless.

### Negative
* **Debuggability:** Logic inside Lua scripts is harder to debug and unit test than Java code.
* **Blocking:** Since Redis is single-threaded, a slow-running Lua script will block the entire Redis instance for all clients. Scripts must be kept to O(1) complexity.

## Compliance
* **Constraint:** Scripts must strictly adhere to a < 1ms execution time budget. No loops over unbounded lists.
* **Fallback:** If Redis is unavailable, the system must "fail open" (allow transaction) to preserve business continuity, while logging the outage.