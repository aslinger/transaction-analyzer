# 2. Embedded ONNX Runtime for Fraud Inference

![ADR-002](https://img.shields.io/badge/ADR--002-Architecture-gray?style=flat-square)
![Status](https://img.shields.io/badge/Status-Accepted-2ea44f?style=flat-square)
![Date](https://img.shields.io/badge/Date-2025--08--02-blue?style=flat-square)
![Impact](https://img.shields.io/badge/Impact-Medium-yellow?style=flat-square)

| Context | Details |
| :--- | :--- |
| **Author** | John Aslinger |
| **Scope** | Fraud Detection Module |
| **Driver** | < 5ms End-to-End Latency Goal |

## Context
The transaction analyzer must evaluate a fraud probability score for every incoming event. The data science team produces models in PyTorch/scikit-learn.

To meet the strict **< 5ms end-to-end latency budget** at 100k TPS, we evaluated the standard "Microservice Pattern" against an "Embedded Pattern":

1.  **External Inference Service (Python/FastAPI/TorchServe):** The industry standard. The Java service makes a REST/gRPC call to a Python service hosting the model.
    * *Pros:* Decouples model lifecycle from application lifecycle. Allows Data Scientists to own the Python runtime.
    * *Cons:* Introduces network overhead (approx. 2-5ms per call), serialization costs, and the operational burden of managing a separate high-scale fleet.
2.  **Embedded ONNX Runtime (Java):** The Java process loads the model directly into memory using the ONNX Runtime (ORT) via JNI (Java Native Interface).
    * *Pros:* Zero-copy memory access (if configured correctly), sub-millisecond inference, simplified deployment (single artifact).
    * *Cons:* "Fat JAR" deployment, potential JVM instability from native code crashes.

## Decision
We will use **Embedded ONNX Runtime** to run inference directly within the Java Ingestion Service.

We will standardize on the **ONNX** format for model exchange, requiring Data Science to export their PyTorch models to `.onnx` files.

## Consequences

### Positive
* **Performance:** Eliminates the network hop, reducing inference latency from ~4ms (RPC) to **< 0.5ms** (In-Process).
* **Throughput:** Removes serialization/deserialization CPU overhead, freeing up resources to handle higher TPS.
* **Infrastructure:** Reduces total cost of ownership (TCO) by eliminating the need for a separate fleet of Python-based GPU/CPU pods.

### Negative
* **Coupling:** A model update requires a redeployment of the Java application (or a complex dynamic reloading mechanism).
* **Stability:** Since ONNX Runtime uses JNI (native C++ code), a segmentation fault in the inference engine can crash the entire JVM, unlike an external service failure which would just throw a timeout.
* **Binary Size:** The Docker image size increases significantly (~300MB) due to bundling native shared libraries (`.so`/`.dll`) for multiple architectures.

## Compliance
* **Validation:** Implementation must include a "Bad Model" circuit breaker—if the model crashes the JVM during a canary deploy, the rollout must automatically halt.
* **Fallback:** If inference fails or times out (internally), the system must "fail open" (allow the transaction) or "fail closed" based on the specific tenant configuration.