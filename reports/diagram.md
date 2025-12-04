# Flow Diagram

```
                           ┌────────────────────┐
                           │       CLIENT       │
                           │ (register/execute) │
                           └───────────┬────────┘
                                       │  HTTP (JSON)
                                       V
                         ┌────────────────────────────┐
                         │          FASTAPI           │
                         │  - /register_function      │
                         │  - /execute_function       │
                         │  - /status/{id}            │
                         │  - /result/{id}            │
                         └───────────┬────────────────┘
                                     │
                      Redis SET/GET  │  Redis PUBLISH "tasks"
                                     V
                ┌───────────────────────────────────────────┐
                │                    REDIS                  │
                │-------------------------------------------│
                │ fxn:{uuid}      -> serialized function    │
                │ task:{uuid}     -> task record JSON       │
                │ tasks:created   -> sorted set index       │
                │ pubsub "tasks"  -> notifies dispatcher    │
                └───────────┬───────────────────────────────┘
                            │ (dispatcher subscribes)
                            V

        ┌────────────────────────────────────────────────────────────────────────┐
        │                              TASK DISPATCHER                           │
        │------------------------------------------------------------------------│
        │ Responsibilities:                                                      │
        │  - Receive task_id from Redis pubsub                                   │
        │  - Load full task record from Redis                                    │
        │  - Mark task RUNNING                                                   │
        │  - Dispatch task -> workers (Local / Pull / Push)                      │
        │  - Receive results or serialized exceptions from workers               │
        │  - Write result + final status back into Redis                         │
        │------------------------------------------------------------------------│
        │ Modes:                                                                 │
        │  LOCAL -> multiprocessing.Pool                                         │
        │  PULL  -> ZMQ REP (workers use REQ)                                    │
        │  PUSH  -> ZMQ ROUTER (workers use DEALER + heartbeats)                 │
        └───────────┬────────────────────────────────────────────────────────────┘
                    │  ZMQ (mode-dependent)
                    V

            ┌────────────────────────────────────────────────────────────┐
            │                         WORKER POOL                        │
            │------------------------------------------------------------│
            │  LOCAL WORKER:                                             │
            │     - Uses mp.Pool                                         │
            │     - Sends results back to dispatcher, not Redis          │
            │                                                            │
            │  PULL WORKER (REQ/REP):                                    │
            │     - REQ: request task                                    │
            │     - async execute via mp.Pool                            │
            │     - REQ: send result -> dispatcher                       │
            │                                                            │
            │  PUSH WORKER (DEALER/ROUTER):                              │
            │     - DEALER: receive task                                 │
            │     - async execute                                        │
            │     - DEALER: send result -> dispatcher                    │
            │     - send heartbeats                                      │
            │                                                            │
            │  execute_fn():                                             │
            │     - deserialize fn + params                              │
            │     - run function                                         │
            │     - serialize result or exception                        │
            └───────────┬────────────────────────────────────────────────┘
                        │  (ZMQ result -> dispatcher)
                        V

        ┌─────────────────────────────────────────────────────────────────────────┐
        │                        DISPATCHER (RESULT HANDLING)                     │
        │-------------------------------------------------------------------------│
        │  Upon receiving worker result:                                          │
        │    - _mark_complete(task_id, result)                                    │
        │    - or _mark_failed(task_id, error_info)                               │
        │    -> These write status + result into Redis                            │
        └───────────┬─────────────────────────────────────────────────────────────┘
                    │
                    V

                ┌───────────────────────────────────────────┐
                │                    REDIS                  │
                │-------------------------------------------│
                │ Writes:                                   │
                │   task:{id}.result                        │
                │   task:{id}.status (COMPLETED or FAILED)  │
                └───────────┬───────────────────────────────┘
                            │  HTTP GET
                            V

                           ┌────────────────────┐
                           │       CLIENT       │
                           │   retrieves result │
                           └────────────────────┘

```
