# 1. Adoption of Java 21 Virtual Threads

![ADR-001](https://img.shields.io/badge/ADR--001-Architecture-gray?style=flat-square)
![Status](https://img.shields.io/badge/Status-Accepted-2ea44f?style=flat-square)
![Date](https://img.shields.io/badge/Date-2025--07--15-blue?style=flat-square)
![Impact](https://img.shields.io/badge/Impact-High-critical?style=flat-square)

| Context | Details |
| :--- | :--- |
| **Author** | John Aslinger |
| **Scope** | Ingestion Service |
| **Driver** | 100k TPS Performance Goal |

## Context
The Transaction Analyzer system requires a high-throughput ingestion layer capable of handling **100,000+ transactions per second (TPS)** with varying latency profiles due to downstream fraud checks (Redis lookups and ONNX inference).

The traditional "Thread-per-Request" model in Java is limited by the operating system's thread capacity. At 100k TPS, even minimal I/O blocking exhausts OS threads, leading to high context-switching overhead and increased memory consumption (approx. 1MB per platform thread).

We considered two primary alternatives to solve this scaling bottleneck:
1.  **Asynchronous/Reactive (Spring WebFlux/Netty):** Offers high throughput but introduces significant cognitive load, complex stack traces ("callback hell"), and incompatibility with thread-local context tools.
2.  **Java 21 Virtual Threads (Project Loom):** Offers the scalability of asynchronous I/O while maintaining the "imperative" synchronous programming model.

## Decision
We will adopt **Java 21 Virtual Threads** (via Spring Boot 3.2+) as the primary concurrency model for the Ingestion Service.

We will configure the embedded Tomcat container to use a virtual thread executor rather than a bounded thread pool.

## Consequences

### Positive
* **Scalability:** We can spawn millions of virtual threads, decoupling throughput from OS thread limits. Blocking operations (e.g., waiting for Redis) unmount the virtual thread, freeing the carrier thread to do other work.
* **Maintainability:** The code remains imperative (synchronous style). There is no need for `Mono`/`Flux` wrappers, making the codebase accessible to engineers without reactive expertise.
* **Observability:** Unlike reactive streams, stack traces remain linear and meaningful, simplifying debugging and profiling.
* **Infrastructure Cost:** Significantly lower memory footprint compared to platform threads allows us to run on smaller Kubernetes nodes.

### Negative
* **Pinning:** Usage of `synchronized` blocks or native methods can "pin" the virtual thread to the carrier thread, negating performance benefits. We must audit dependencies (especially older JDBC or logging libraries) to ensure they are Loom-compatible.
* **Throttling:** Without a bounded thread pool, it is easier to overwhelm downstream resources (e.g., the database). We must implement application-level rate limiting (e.g., Resilience4j Bulkheads) to protect dependencies.

## Compliance
* **Monitor:** Use JDK Flight Recorder (JFR) to monitor for "pinned threads" events during load testing.
* **Verify:** Dependencies must be upgraded to versions compatible with Java 21 (e.g., switching from `synchronized` to `ReentrantLock` internally).