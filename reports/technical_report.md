**Function-as-a-Service (FaaS) Platform** 
**Technical Report**

------------------------------------------------------------------------

# 1. Introduction

This project implements **MPCSFaaS**, a lightweight
Function-as-a-Service (FaaS) platform that enables users to register
Python functions, execute them asynchronously, and retrieve results
through a REST API. The platform includes:

-   A **FastAPI-based service layer** for function registration, task
    creation, and status/result retrieval.
-   A **Redis backend** used as both a distributed key-value store and a
    task-pubsub message broker.
-   A **Task Dispatcher**, responsible for moving tasks from Redis to
    workers, tracking worker state, and updating task results.
-   A **Worker pool**, implemented using Python's multiprocessing module
    and coordinated via ZeroMQ (ZMQ).

The system supports three execution modes:

1.  **Local mode** --- dispatch tasks to a local multiprocessing pool. 
2.  **Pull mode** --- workers request tasks (REQ/REP pattern). 
3.  **Push mode** --- dispatcher pushes tasks to workers (ROUTER/DEALER
    pattern with heartbeats).

The goal was to build a fault-tolerant distributed system capable of
executing many concurrent tasks with low latency, correct error
propagation, and robust worker-failure handling.

------------------------------------------------------------------------

# 2. System Architecture

The system consists of three major components: the REST service, Redis,
and the task dispatcher + worker pool.

------------------------------------------------------------------------

## 2.1 REST API Service (FastAPI)

### Files:

'api.py', 'models.py', 'errors.py', 'serialize.py', 'main.py'

The REST service exposes four endpoints:

### **1. /register_function**

-   Accepts a function name + serialized function payload. 

-   Generates a UUID. 

-   Stores the function in Redis using the key pattern:

        fxn:{function_id}

### **2. /execute_function**

-   Accepts a function UUID and serialized input arguments. 

-   Fetches the registered function from Redis. 

-   Creates a task stored at:

        task:{task_id}

-   Publishes the task ID to Redis' 'tasks' pubsub channel.

### **3. /status/{task_id}**

Returns the current task status ('QUEUED', 'RUNNING', 'COMPLETED',
'FAILED') from Redis.

### **4. /result/{task_id}**

Returns serialized results or serialized exceptions.

------------------------------------------------------------------------

## Serialization

Serialization uses **Dill + Base64** ('serialize.py'), allowing
arbitrary Python functions, closures, nested functions, and exception
objects to be transported through Redis and ZMQ.

------------------------------------------------------------------------

## Error Handling

'errors.py' standardizes FastAPI HTTP exceptions for:

-   Missing functions 
-   Missing tasks 
-   Invalid payloads 
-   Worker failures 
-   Serialization errors

------------------------------------------------------------------------

## 2.2 Redis

### File:

'database.py'

Redis is used as:

### 1. **A distributed key-value store**

Storing registered functions and task documents.

### 2. **A distributed pub/sub message broker**

Dispatcher gets immediate notifications when tasks are created.

------------------------------------------------------------------------

### Task Document Structure

    {
      "task_id": str,
      "status": "QUEUED" | "RUNNING" | "COMPLETED" | "FAILED",
      "fxn_payload": str,
      "param_payload": str,
      "result": Optional[str],
      "created_ts": float,
      "updated_ts": float
    }

### Keys Used

-   'fxn:{function_id}'
-   'task:{task_id}'
-   'tasks:created'

Workers **never** access Redis directly --- all communication goes
through the dispatcher.

A complete end-to-end architecture and message-flow diagram is provided in the **diagrams.md** file

------------------------------------------------------------------------

# 3. Execution Modes

------------------------------------------------------------------------

## 3.1 Local Mode

**File:** 'local_worker.py'

Local mode uses a **multiprocessing Pool**.

### Workflow

1.  Dispatcher receives task ID. 
2.  Fetches full task from Redis. 
3.  Marks the task 'RUNNING'. 
4.  Executes the function using 'apply_async'. 
5.  Polls for future completion and updates Redis.

------------------------------------------------------------------------

## 3.2 Pull Mode (REQ/REP Workers)

**Files:** 
'pull_dispatcher.py', 'pull_worker.py'

This mode uses request-driven task acquisition.

### Communication Pattern

-   Dispatcher -> ZMQ **REP**
-   Worker -> ZMQ **REQ**

Workers lock their REQ socket due to ZMQ's strict send/receive ordering.

### Workflow

1.  Worker registers with dispatcher. 
2.  Worker repeatedly sends '{ "type": "request" }'. 
3.  Dispatcher either:
    -   Sends a task, or 
    -   Sends '{ "type": "no_task" }' 
4.  Worker executes task asynchronously. 
5.  Worker returns result.

### Deadline Failure Detection

Each RUNNING task is timestamped. 
If execution exceeds 'DEADLINE', dispatcher marks it FAILED with a
'WorkerFailure' exception.

------------------------------------------------------------------------

## 3.3 Push Mode (DEALER/ROUTER Workers)

**Files:** 
'push_dispatcher.py', 'push_worker.py'

This mode implements load-balanced asynchronous communication.

### Communication Pattern

-   Dispatcher -> ZMQ **ROUTER**
-   Worker -> ZMQ **DEALER**

Workers set socket identity to their UUID.

------------------------------------------------------------------------

### Worker Registration

Workers send:

    {
      "type": "register",
      "worker_id": ...,
      "num_procs": ...
    }

Dispatcher stores worker info:

    {
      "ident": zmq_identity,
      "num_procs": int,
      "running": set(),
      "last_seen": timestamp
    }

------------------------------------------------------------------------

### Heartbeat Monitoring

Workers send heartbeats every 'HEARTBEAT_INTERVAL'.

Dispatcher checks for dead workers:

    if now - last_seen > HEARTBEAT_TIMEOUT

Dead workers -> all of their tasks fail with WorkerFailure.

------------------------------------------------------------------------

### Load Balancing

Dispatcher assigns new tasks to the worker with **fewest running
tasks**:

    min(workers, key=lambda w: len(workers[w]["running"]))

This ensures fair distribution of tasks.

------------------------------------------------------------------------

# 4. Worker Pool

**Files:** 
'base_worker.py', 'executor.py'

Workers contain:

-   A multiprocessing Pool 
-   ZMQ communication 
-   Future tracking 
-   Heartbeat logic (push mode) 
-   Task request logic (pull mode)

------------------------------------------------------------------------

## Task Execution ('executor.py')

1.  Deserialize function. 
2.  Deserialize '(args, kwargs)' tuple. 
3.  Execute function. 
4.  Serialize and return result. 
5.  If exception -> serialize exception.

------------------------------------------------------------------------

# 5. Task Lifecycle

1.  **QUEUED** --- task created in Redis. 
2.  **RUNNING** --- dispatcher assigns to worker. 
3.  **COMPLETED** --- serialized result returned. 
4.  **FAILED** --- on exception, worker death, or deadline.

Lifecycle controlled via 'update_status()' and 'save_result()'.

------------------------------------------------------------------------

# 6. Fault Tolerance

------------------------------------------------------------------------

## 6.1 Task-Level Faults

If user function raises an exception:

-   Executor serializes the exception. 
-   Dispatcher stores it in Redis as a FAILED task.

------------------------------------------------------------------------

## 6.2 Worker-Level Faults

### Pull Mode:

-   Deadline-based. 
-   Exceeds deadline -> WorkerFailure.

### Push Mode:

-   Heartbeat-based. 
-   Missed heartbeat -> worker dead -> all tasks FAILED.

This matches spec requirements.

------------------------------------------------------------------------

# 7. Design Decisions

### 1. Dill + Base64 for serialization

Allows arbitrary Python function serialization.

### 2. Workers hold process pools

Allows multi-task parallel execution per worker.

### 3. Pub/Sub eventing for tasks

Prevents polling Redis continuously.

### 4. Shared base classes for dispatchers/workers

Avoids duplicated logic.

### 5. Load-based scheduling in push mode

Minimizes worker overloading.

------------------------------------------------------------------------

# 8. Limitations and Future Work

### Current Limitations

-   No task retry mechanism. 
-   No API authentication. 
-   No persistent storage. 
-   No worker auto-scaling. 
-   No distributed dispatcher. 
-   No task cancellation. 
-   No payload compression.

### Future Enhancements

-   Add retries. 
-   Persistent logs for tasks. 
-   Multi-dispatcher coordinator. 
-   More efficient ZMQ backpressure control. 
-   Worker autoscaling logic.

------------------------------------------------------------------------

# 9. Running the System

This section describes how to launch all components of the MPCSFaaS platform.
Before running the service, all required dependencies must be installed using
the provided 'requirements.txt' file.

To install dependencies:

    pip install -r requirements.txt
    
Your project includes three top-level entry-point scripts:

- 'main.py' — FastAPI web service  
- 'task_dispatcher.py' — Dispatcher (local, pull, push modes)  
- 'run_worker.py' — Worker launcher (pull or push workers)  

------------------------------------------------------------------------

## 9.1 Start Redis

A Redis server must be running before launching any part of the system:

'''
redis-server
'''

------------------------------------------------------------------------

## 9.2 Start the FastAPI Web Service

The web API is defined in 'main.py' and can be started with:

'''
uvicorn main:app --reload
'''

This exposes:

- '/register_function'
- '/execute_function'
- '/status/{task_id}'
- '/result/{task_id}'

------------------------------------------------------------------------

## 9.3 Start the Task Dispatcher

The dispatcher is launched using 'task_dispatcher.py'.  
It supports three execution modes: **local**, **pull**, and **push**.

### **Local Mode**

Runs all tasks inside a multiprocessing pool within the dispatcher:

'''
python task_dispatcher.py -m local -w 4
'''

### **Pull Mode**

Starts a dispatcher using a ZMQ **REP** socket:

'''
python task_dispatcher.py -m pull -p 5555
'''

### **Push Mode**

Starts a dispatcher using a ZMQ **ROUTER** socket:

'''
python task_dispatcher.py -m push -p 5555
'''

------------------------------------------------------------------------

## 9.4 Start Workers (for Pull or Push Modes)

Workers are started with 'run_worker.py'.

### **Pull Worker**

'''
python run_worker.py pull 4 tcp://localhost:5555
'''

### **Push Worker**

'''
python run_worker.py push 4 tcp://localhost:5555
'''

Workers automatically connect to the dispatcher via ZMQ.

------------------------------------------------------------------------

## 9.5 Full Example Workflow

1. **Install dependencies**
   '''
   pip install -r requirements.txt
   '''

2. **Start Redis**
   '''
   redis-server
   '''

3. **Start API service**
   '''
   uvicorn main:app
   '''

4. **Start Dispatcher (choose pull/push/local)**
   '''
   python task_dispatcher.py -m pull -p 5555
   '''

5. **Start Worker(s)**
   '''
   python run_worker.py pull 4 tcp://localhost:5555
   '''

6. **Use the API**
   - POST '/register_function'
   - POST '/execute_function'
   - GET '/status/{task_id}'
   - GET '/result/{task_id}'

------------------------------------------------------------------------


# 10. Conclusion

This project implements a functional, fault-tolerant FaaS platform
adhering closely to the MPCSFaaS specification. It provides:

-   A clean REST API 
-   A Redis-backed task queue 
-   Three execution modes 
-   Fault tolerance through deadlines and heartbeats 
-   Distributed execution using ZMQ 
-   Flexible serialization enabling arbitrary Python functions

The system demonstrates principles of concurrency, message passing, worker scheduling, and error propagation.

