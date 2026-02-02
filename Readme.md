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

1. **Stateful Layer:** [Redis Sliding Windows](docs/adr/003-redis-velocity-checks.md) for velocity checks (e.g., "10 transactions in 10 seconds").
2. **ML Layer:** [Embedded ONNX Runtime](docs/adr/002-embedded-onnx-inference.md) for real-time inference without network latency.
3. **Resilience Layer:** [Thread Pool Bulkheads](docs/adr/004-thread-pool-bulkheading.md) via Lane Management to isolate tenant load.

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
## 🏗 Architecture & Decisions
This system is engineered for **100k TPS** with a strict <5ms p99 latency budget. Key architectural trade-offs are documented below:

| ID                                                 | Decision                    | Status                                                                      | Context |
|:---------------------------------------------------|:----------------------------|:----------------------------------------------------------------------------| :--- |
| [ADR-001](docs/adr/001-java-virtual-threads.md)    | **Java 21 Virtual Threads** | ![Accepted](https://img.shields.io/badge/Accepted-2ea44f?style=flat-square) | Concurrency model for high-throughput I/O. |
| [ADR-002](docs/adr/002-embedded-onnx-inference.md) | **Embedded ONNX Runtime**   | ![Accepted](https://img.shields.io/badge/Accepted-2ea44f?style=flat-square) | Zero-network latency for AI inference. |
| [ADR-003](docs/adr/003-redis-velocity-checks.md)   | **Redis Lua Velocity**      | ![Accepted](https://img.shields.io/badge/Accepted-2ea44f?style=flat-square) | Atomic sliding windows without locks. |
| [ADR-004](docs/adr/004-thread-pool-bulkheading.md) | **Thread Pool Bulkheads**   | ![Accepted](https://img.shields.io/badge/Accepted-2ea44f?style=flat-square) | Sharded processing lanes to prevent starvation. |

> *See [docs/adr/](docs/adr/) for the full decision log.*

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