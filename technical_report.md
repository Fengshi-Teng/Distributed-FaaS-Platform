
# Distributed Task Execution System  
### Implementation, Architecture, and Limitations  
### Author: Fengshi Teng

## Overview

This project implements a distributed task execution framework supporting three execution modes:

- **local** — executes tasks directly inside local worker processes  
- **pull** — worker-driven scheduling using a REQ/REP model  
- **push** — dispatcher-driven scheduling using a ROUTER/DEALER architecture  

The system uses:

- **ZeroMQ** for high-performance messaging  
- **Redis** for queueing and task metadata  
- **Multiprocessing** for worker pools  
- **FastAPI** for task registration/execution  
- **A benchmark client** for measuring latency, overhead, throughput, and scaling

This README provides a technical explanation of the implementation and discusses its design limitations.

---

## 1. System Architecture

### 1.1 Dispatcher

The dispatcher is the central controller responsible for:

- Receiving API execution requests  
- Pushing or serving tasks to workers  
- Tracking worker availability  
- Updating Redis task metadata  

### 1.2 Worker Processes

Workers execute functions and report results.

| Mode  | Scheduling | Message Pattern | Dispatcher Load |
|-------|------------|-----------------|------------------|
| local | local list | none | minimal |
| pull  | worker requests tasks | REQ → REP | very low |
| push  | dispatcher pushes tasks | ROUTER → DEALER | high |

### 1.3 Redis

Used to persist:

- `TaskQueue` (FIFO)  
- Task metadata: status, result, error  
- Temporary local-mode execution records  

---

## 2. Implementation Details

### 2.1 Local Mode

Local workers directly:

- Pop tasks from a Python list  
- Execute functions  
- Write results to Redis  

No messaging overhead.  
Serves as the **baseline** to measure distributed overhead.

---

### 2.2 Pull Mode — Worker-Driven (REQ/REP)

**Pull mode** uses ZeroMQ REQ/REP.  
Each worker owns a **dedicated REQ socket**, independently pulling tasks.
(I didn't use a single socket shared.)

#### ZMQ Setup

Dispatcher:
```python
socket = context.socket(zmq.REP)
socket.bind("tcp://*:PORT")
```

Worker:
```python
socket = context.socket(zmq.REQ)
socket.connect("tcp://dispatcher:PORT")
```

#### Detailed Workflow

1. Worker sends:
   ```
   { "type": "request_task" }
   ```
2. Dispatcher performs:
   ```
   task_id = redis.rpop("TaskQueue")
   ```
3. Dispatcher returns the task payload.  
4. Worker executes the function.  
5. Worker sends back:
   ```
   { "type": "task_result", ... }
   ```
6. Dispatcher updates Redis.
7. Deadline monitor (single thread).

Pull achieves **very low, stable overhead** and near-perfect scaling.

---

### 2.3 Push Mode — Dispatcher-Driven (ROUTER/DEALER)

**Push mode** uses ZeroMQ ROUTER/DEALER.  
Workers share a DEALER socket and set ZMQ identities.

#### ZMQ Setup

Dispatcher:
```python
router = context.socket(zmq.ROUTER)
router.bind("tcp://*:PORT")
```

Worker:
```python
dealer = context.socket(zmq.DEALER)
dealer.setsockopt(zmq.IDENTITY, worker_id_bytes)
dealer.connect("tcp://dispatcher:PORT")
```

#### Detailed Workflow

1. Worker registers:
   ```
   { "type": "register_worker", "worker_id": ... }
   ```
2. Dispatcher tracks available workers (single thread).
3. Dispatcher receive tasks from frontend (single thread).  
4. Dispatcher selects a worker (round-robin). 
5. Sends task via:
   ```
   [worker_id, b"", payload]
   ```
6. Worker executes the task.  
7. Worker sends back results through DEALER. 
8. Heart-beat monitor (single thread).

Push overhead is **1–2 orders of magnitude** higher than pull for short tasks.

---

## 3. Graceful Shutdown

Implemented via:

- SIGINT/SIGTERM signal handlers  
- Worker-side shutdown flags  
- ZMQ socket cleanup  
- Dispatcher publishing shutdown commands  
- Worker termination with timeout fallback  

This prevents zombie processes and stale Redis state.

---

## 4. Benchmarking and Performance Results

The benchmark client measures:

- **total_time**  
- **average latency**  
- **overhead vs local**  
- **throughput**  
- **push vs pull comparisons**  
- **scaling curves (sleep: 25s ideal)**  

Findings:

1. **Total time and latency match theoretical expectations**  
2. **Pull overhead is extremely small and stable**  
3. **Push overhead is significantly larger but decreases as workers increase**  
4. **Sleep workload scales perfectly (≈25s across all workers)**  
5. **Throughput: pull > push for no-op; equal for sleep**  

---

## 5. Limitations of the Approach

### 5.1 Push Mode Bottleneck

- Centralized routing  
- Worker queue management  
- ROUTER multi-frame overhead  
- Single-threaded scheduling loop  

### 5.2 No Worker Discovery or Auto-Scaling

Missing:
- Auto-scaling  
- Service discovery  

### 5.3 No Reliability Guarantees

No:

- retries  
- at-least-once semantics  
- exactly-once execution  
- task recovery  

### 5.4 Single Point of Failure

Dispatcher failure stops the entire system.

### 5.5 No Sandboxing or Resource Limits

Worker execution is not isolated from the system.
