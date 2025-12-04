# MPCSFaaS — Function-as-a-Service Platform

A lightweight serverless execution engine built with **FastAPI**, **Redis**, **ZeroMQ**, and **Python multiprocessing**.  
Users can register Python functions, execute them asynchronously, and retrieve results through a REST API.

## Features
- Register and execute arbitrary Python functions (Dill-based serialization)
- Three dispatcher modes: **Local**, **Pull (REQ/REP)**, **Push (ROUTER/DEALER)**
- Parallel execution across multiple workers and processes
- Fault tolerance via **deadlines** (pull mode) and **heartbeats** (push mode)
- Redis-backed task lifecycle: `QUEUED → RUNNING → COMPLETED / FAILED`

## Running the System
```bash
# Start API
uvicorn main:app

# Start dispatcher
python task_dispatcher.py -m [local|pull|push] -p 5555

# Start workers
python run_worker.py pull 4 tcp://localhost:5555
python run_worker.py push 4 tcp://localhost:5555
