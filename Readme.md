# High-Throughput Transaction Analyzer

> **A Distributed Fraud Detection System: Embedded AI, Stateful Stream Processing, and Operational Control Planes.**

![Java](https://img.shields.io/badge/Java-21-orange?logo=java)
![Spring Boot](https://img.shields.io/badge/Framework-Spring_Boot_3-green?logo=springboot)
![AI](https://img.shields.io/badge/AI-ONNX_Runtime-blueviolet?logo=onnx)
![Architecture](https://img.shields.io/badge/Architecture-Event--Driven-blue?logo=apachekafka)
![State](https://img.shields.io/badge/State-Redis_Sliding_Windows-red?logo=redis)

## 🏗️ Architecture Overview

This system ingests high-velocity financial transactions, processes them using **Virtual Threads** for concurrency, and
applies a multi-layered fraud detection strategy:

1. **Stateful Layer:** Redis Sliding Windows for velocity checks (e.g., "10 transactions in 10 seconds").
2. **ML Layer:** Embedded ONNX Runtime for real-time inference without network latency.
3. **Operational Layer:** Dynamic Control Plane to adjust risk thresholds at runtime.

## 🏗 Architecture & Decisions
This system is engineered for **100k TPS** with a strict <5ms p99 latency budget. Key architectural trade-offs are documented below:

| ID | Decision | Status | Context |
| :--- | :--- | :--- | :--- |
| [ADR-001](docs/adr/001-java-virtual-threads.md) | **Java 21 Virtual Threads** | ![Accepted](https://img.shields.io/badge/Accepted-2ea44f?style=flat-square) | Concurrency model for high-throughput I/O. |
| [ADR-002](docs/adr/002-embedded-onnx-inference.md) | **Embedded ONNX Runtime** | ![Accepted](https://img.shields.io/badge/Accepted-2ea44f?style=flat-square) | Zero-network latency for AI inference. |
| [ADR-003](docs/adr/003-redis-velocity-checks.md) | **Redis Lua Velocity** | ![Accepted](https://img.shields.io/badge/Accepted-2ea44f?style=flat-square) | Atomic sliding windows without locks. |

> *See [docs/adr/](docs/adr/) for the full decision log.*

```mermaid
graph TD
%% Actors
  Admin(("Ops Admin"))
  Generator(("Load Generator"))

%% Infrastructure
  subgraph "Infrastructure"
    Kafka["Kafka Cluster<br/>Topic: transactions"]
    DLQ["Kafka Topic<br/>transactions-dlq"]
    Redis[("Redis Cache<br/>Sliding Windows")]
  end

%% Processor Service
  subgraph "Spring Boot Microservice"
    Consumer["Kafka Consumer"]
    LaneManager["Lane Manager<br/>(Virtual Threads)"]

    subgraph "Fraud Processor"
      RateLimit["Rate Limiter<br/>(Redis ZSET)"]
      Circuit["Circuit Breaker<br/>(Resilience4j)"]
      ONNX["ONNX Runtime<br/>(Embedded AI Model)"]
    end

    Control["Control Plane API<br/>(HTTP 8080)"]
  end

%% Flows
  Generator -->|JSON Stream| Kafka
  Kafka -->|Consume| Consumer
  Consumer -->|Route by UserID| LaneManager
  LaneManager -->|Submit Task| RateLimit

%% Logic Flow
  RateLimit <-->|"1. Check Velocity"| Redis
  RateLimit -->|"2. If Allowed"| Circuit
  Circuit -->|"3. Run Inference"| ONNX

%% Ops & Output
  ONNX -->|"Detection Alert"| Logs[Console Logs]
  Circuit -->|"Error/Fail"| DLQ
  Admin -->|"curl /config"| Control
  Control -.->|"Hot Reload"| Circuit
```

---

## 💡 Design Decisions & Trade-offs

### 1. Embedded AI (ONNX) over HTTP APIs

**Decision:** Exported the Python model to `.onnx` and loaded it directly into the Java process using `onnxruntime`.

* **Pros:** **Zero network latency**. Inference takes <0.5ms vs 100ms for an external REST call. Allows the system to
  handle 10k+ TPS on a single node.
* **Cons:** Coupling. The model deployment requires a service redeploy (unless built with a hot-reload watcher).

### 2. Virtual Threads (Project Loom)

**Decision:** Used Java 21 `Executors.newVirtualThreadPerTaskExecutor()` inside a custom `LaneManager`.

* **Pros:** The "Thread-per-Request" model is readable and debuggable, unlike Reactive Streams (WebFlux), while matching
  their throughput.
* **Cons:** Slightly higher heap usage than non-blocking event loops.

### 3. Stateful Velocity Checks (Redis ZSET)

**Decision:** Implemented Sliding Window Rate Limiting using Redis Sorted Sets (`ZADD`, `ZREMRANGEBYSCORE`).

* **Pros:** Mathematically accurate. Detects attacks that straddle the "top of the minute" (which Fixed Windows miss).
* **Cons:** Higher memory/CPU cost on Redis compared to simple counters. Mitigated by aggressive TTLs (Expiry).

### 4. Bulkheading (Lane Management)

**Decision:** Sharded processing into isolated thread pools based on User ID.

* **Pros:** A single "Noisy Neighbor" (or a user under attack) cannot starve the thread pool for other users.
* **Cons:** Added complexity in the consumer routing logic.

---

## ⚡ Getting Started

### Prerequisites

* **Java 21** (Required for Virtual Threads)
* **Maven 3.9+**
* **Docker & Docker Compose**

### 1. Start Infrastructure

Spin up Kafka, Zookeeper, and Redis.

```bash
docker-compose up -d
```

### 2. Build the Application

Compile the code and run the comprehensive test suite (Unit + Integration).

```bash
mvn clean verify
```

*Note: This project enforces **80% Code Coverage** via JaCoCo.*

### 3. Run the Analyzer

Start the main fraud detection microservice.

```bash
mvn spring-boot:run
```

* **Health Check:** `http://localhost:8080/health`
* **Console:** Watch for the startup log `🚀 StreamConsumer Started...`

### 4. Run the Load Generator

Open a second terminal to start the manual data ingestion utility. This mimics a live transaction stream.

```bash
mvn exec:java "-Dexec.mainClass=aslinger.service.IngestionService" "-Dexec.classpathScope=test"
```

---

## 🎮 Demo Scenarios

The `Load Generator` automatically cycles through three distinct traffic patterns. Watch the analyzer console to see the
system react.

| Scenario             | Probability | Logic Triggered        | Log Output                       |
|:---------------------|:------------|:-----------------------|:---------------------------------|
| **Normal Traffic**   | 99.5%       | None                   | (Silent)                         |
| **Velocity Attack**  | 0.2%        | Redis Sliding Window   | `🚨 VELOCITY FRAUD (User: ...)`  |
| **High-Value Theft** | 0.3%        | Dynamic Config (> $8k) | `🚨 MANUAL THRESHOLD FRAUD ...`  |
| **Complex Fraud**    | N/A         | AI Inference (ONNX)    | `🤖 AI MODEL FRAUD DETECTED ...` |

---

## ⚙️ Operational Control Plane

The system exposes a REST API to adjust behavior without redeploying.

**Example: Lower the fraud threshold live during a demo:**

```bash
# Change threshold from default $8,000 to $500
curl "http://localhost:8080/config?threshold=500.0"
```

*The application logs will immediately reflect the configuration change.*