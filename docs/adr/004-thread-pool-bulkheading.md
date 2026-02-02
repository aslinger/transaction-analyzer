# 4. Thread Pool Bulkheading (Lane Management)

![ADR-004](https://img.shields.io/badge/ADR--004-Architecture-gray?style=flat-square)
![Status](https://img.shields.io/badge/Status-Accepted-2ea44f?style=flat-square)
![Date](https://img.shields.io/badge/Date-2025--08--20-blue?style=flat-square)
![Impact](https://img.shields.io/badge/Impact-High-critical?style=flat-square)

| Context | Details |
| :--- | :--- |
| **Author** | John Aslinger |
| **Scope** | Ingestion & Processing |
| **Driver** | Multi-tenant Resilience |

## Context
The system processes transactions for multiple distinct users/tenants concurrently. In a traditional shared thread pool model, a single "Noisy Neighbor" (a user flooding the system with requests) or a "Poison Tenant" (a user whose data triggers slow edge cases) can exhaust all available worker threads.

If User A spikes to 50,000 TPS, they could monopolize the CPU, causing User B (sending 10 TPS) to experience timeouts. This violates our isolation guarantees and availability SLAs.

We evaluated standard Rate Limiting vs. architectural Bulkheading:
1.  **Global Rate Limiting:** Protects the infrastructure but does not ensure fairness. The queue still fills up with User A's requests before rejection happens.
2.  **Bulkheading (Lane Management):** Physically or logically separating resources so that a failure in one partition does not cascade to others.

## Decision
We will implement a **Logical Bulkhead Pattern** using a custom "Lane Manager."

Incoming transactions will be hashed by `userID` and routed to isolated Virtual Thread executors (Lanes).
* **Formula:** `LaneID = hash(UserID) % TotalLanes`
* Each Lane has a bounded semaphore to limit concurrency for that specific slice of traffic.

## Consequences

### Positive
* **Fault Isolation:** If Lane 1 is blocked (e.g., processing complex fraud checks for User A), Lane 2 remains free to process User B's transactions instantly.
* **Fairness:** High-volume users cannot starve low-volume users. They only saturate their own assigned lane.
* **Backpressure:** We can apply backpressure (rejecting requests) specifically to the saturated lane without affecting global health.

### Negative
* **Complexity:** Requires a custom dispatcher in front of the execution logic.
* **Capacity Planning:** If the hashing is uneven (hot spotting), one lane might be overwhelmed while others are idle. We must choose a sufficiently large number of lanes (e.g., 1024) to minimize collisions.

## Compliance
* **Metric:** Monitor `LaneSaturation` (percentage of active threads per lane). Alert if any single lane stays at 100% capacity for > 10 seconds.
* **Test:** Chaos testing must simulate a single user flooding the system while a probe user attempts to send normal traffic; the probe user must see < 5ms latency.