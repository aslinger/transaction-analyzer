# High-Throughput Transaction Analyzer
> **A Distributed Fraud Detection System architecture: Embedded AI, Stateful Stream Processing, and Operational Control Planes.**

![Java](https://img.shields.io/badge/Java-21-orange)
![AI](https://img.shields.io/badge/AI-ONNX_Runtime-blueviolet)
![Architecture](https://img.shields.io/badge/Architecture-Event--Driven-blue)
![State](https://img.shields.io/badge/State-Redis_Sliding_Windows-red)

## 🏗️ Architecture Overview

This system ingests high-velocity financial transactions, processes them using **Virtual Threads** for concurrency, and applies a multi-layered fraud detection strategy:
1.  **Stateful Layer:** Redis Sliding Windows for velocity checks (e.g., "5 transactions in 10 seconds").
2.  **ML Layer:** Embedded ONNX Runtime for real-time inference (Random Forest model) without network latency.
3.  **Operational Layer:** Dynamic Control Plane to adjust risk thresholds at runtime.

```mermaid
graph TD
%% Actors
    Attacker(("User / Attacker"))
    Admin(("Ops Admin"))

%% Ingestion Layer
    subgraph "Ingestion Layer"
        Ingest["Ingestion Service<br/>(Java 21 + Virtual Threads)"]
        Trace["Distributed Tracing<br/>(TraceIDGen)"]
    end

%% Storage & Messaging Layer
    subgraph "Infrastructure"
        Kafka["Kafka Cluster<br/>Topic: transactions"]
        DLQ["Kafka Topic<br/>transactions-dlq"]
        Redis[("Redis Cache<br/>Sliding Windows")]
    end

%% Processing Layer
    subgraph "Processor Service (The Brain)"
        Consumer["Kafka Consumer"]
        Striped["Striped Executor<br/>(Key-Ordered Concurrency)"]
        RateLimit["Rate Limiter<br/>(Redis ZSET)"]
        Circuit["Circuit Breaker<br/>(Resilience4j)"]
        ONNX["ONNX Runtime<br/>(Embedded AI Model)"]
        Control["Control Plane<br/>(HTTP 8081)"]
    end

%% Flows
    Attacker -->|HTTP / Load| Ingest
    Ingest --> Trace
    Trace -->|Produce| Kafka

    Kafka -->|Consume| Consumer
    Consumer --> Striped

%% Processing Logic
    Striped -->|"1. Check Velocity"| RateLimit
    RateLimit <-->|"Read/Write State"| Redis

    RateLimit -->|"2. If Allowed"| Circuit
    Circuit -->|"3. Run Inference"| ONNX

%% Ops & Resilience
    Consumer -->|"Parse Error / Fail"| DLQ
    Admin -->|"curl /config"| Control
    Control -.->|"Dynamic Update"| RateLimit
```

### Key Components
* **Ingestion Service:** Generates synthetic transaction load, including simulated "Velocity Attacks" from bad actors. Uses Distributed Tracing (`TraceID`).
* **Processor Service:** The core engine.
    * **Concurrency:** Striped Executor Pattern (Consistent Hashing) to guarantee ordering per user.
    * **AI:** Runs a pre-trained Scikit-Learn model natively in JVM memory via ONNX.
    * **Resilience:** Circuit Breakers protect the AI inference path.
* **Control Plane:** Embedded HTTP server (Port 8081) for Health Checks and Config Injection.

---

## Design Decisions

### 1. Embedded AI (ONNX) over HTTP APIs
**Decision:** Exported the Python model to `.onnx` and loaded it directly into the Java process using `onnxruntime`.
**Trade-off:**
* *Pros:* **Zero network latency**. Inference takes <0.5ms vs 100ms for an external REST call. Allows the system to handle 10k+ TPS on a single node.
* *Cons:* Coupling. The model deployment requires a service redeploy (unless built with a hot-reload watcher).

### 2. Virtual Threads (Project Loom)
**Decision:** Used Java 21 `newVirtualThreadPerTaskExecutor`.
**Trade-off:**
* *Pros:* The "Thread-per-Request" model is readable and debuggable, unlike Reactive Streams (WebFlux), while matching their throughput.
* *Cons:* Slightly higher heap usage than non-blocking event loops.

### 3. Stateful Velocity Checks (Redis ZSET)
**Decision:** Implemented Sliding Window Rate Limiting using Redis Sorted Sets.
**Trade-off:**
* *Pros:* Mathematically accurate. Detects attacks that straddle the "top of the minute" (which Fixed Windows miss).
* *Cons:* Higher memory/CPU cost on Redis. Mitigated by aggressive TTLs (Expiry).

---

## 🛠️ Setup & Running

### Prerequisites
* Docker & Docker Compose
* Java 21 (JDK)
* Python 3.x (For model training)

### 1. Start Infrastructure
Spin up Kafka, Zookeeper, and Redis.
```bash
# -v is optional, but helps clear old state
docker-compose down -v
docker-compose up -d