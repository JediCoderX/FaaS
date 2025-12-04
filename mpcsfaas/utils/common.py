QUEUED = "QUEUED"
RUNNING = "RUNNING"
DONE = "COMPLETED"
FAIL = "FAILED"

# Keys / key patterns
# JSON: { "name": str, "payload": str, "created_ts": float }
FXN_KEY = "fxn:{function_id}"
# JSON: { "task_id": str, "status": str, "fxn_payload": str, "param_payload": str, "result": Optional[str], "created_ts": float, "updated_ts": float }
TASK_KEY = "task:{task_id}"
# ZSET: score=created_ts, member=task_id
TASK_INDEX_Z = "tasks:created"

# Pub/Sub channel
TASKS_CHANNEL = "tasks"

# Hearbeat for Push Mode
HEARTBEAT_INTERVAL = 0.2
HEARTBEAT_TIMEOUT = 1.0

# Deadline for Pull Mode
DEADLINE = 10.0
