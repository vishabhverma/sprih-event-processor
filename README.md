# Asynchronous Event Processing System

A high-performance FastAPI microservice designed to handle asynchronous event processing. The system uses dedicated background workers and queues to ensure non-blocking execution with strict FIFO ordering.

## Key Features

- **Asynchronous API**: Returns `202 Accepted` immediately, offloading work to background workers.
- **Dedicated Workers**: Separate queues for **EMAIL**, **SMS**, and **PUSH** so that a slow Email doesn't block a fast Push.
- **Strict FIFO**: Ensures messages are processed in the exact order they were received within each type.
- **Graceful Shutdown**: The system captures termination signals (SIGINT) and waits for all active and queued tasks to finish before stopping.
- **Simulated Real-world Logic**:
    - **EMAIL**: 5s delay
    - **SMS**: 3s delay
    - **PUSH**: 2s delay
    - **Failures**: 10% random failure rate with detailed logging.

---

## Prerequisites

- **Docker** and **Docker Compose**
- **Python 3.11+** (if running outside Docker)

---

## Getting Started

### 1. Build and Start the System
This command builds the image, runs the internal test suite (to ensure stability), and starts the server.
```bash
docker compose up --build