from abc import ABC, abstractmethod
from typing import Any
import json
from ..service import database
from ..utils.common import RUNNING, DONE, FAIL


# Wait for new task notifications from Redis
# Fetch task details
# Mark task as running
# Send task to a worker
# Receive result
# Store result back to Redis
# Mark task COMPETE or FAILED
class BaseDispatcher(ABC):
    def __init__(self):
        # Connect to Redis once.
        self.redis = database.get_redis()
        self.pubsub = database.get_pubsub()

    @abstractmethod
    def run(self):
        pass

    # Shared helper methods
    def _mark_running(self, task_id: str):
        database.update_status(task_id, RUNNING)

    def _mark_complete(self, task_id: str, result: Any):
        database.save_result(task_id, result)
        database.update_status(task_id, DONE)

    def _mark_failed(self, task_id: str, error_info: Any):
        database.save_result(task_id, error_info)
        database.update_status(task_id, FAIL)

    # Return full task record from task id: id, args, status, result
    def _get_task(self, task_id: str):
        key = f"task:{task_id}"
        raw = self.redis.get(key)
        if not raw:
            raise KeyError(f"Task {task_id} not found")
        return json.loads(raw)

    # PUBSUB task reception
    def _get_new_task(self):
        # Wait for a new message on Redis pubsub, every dispatcher uses this to get task_ids.
        msg = self.pubsub.get_message(timeout=0.01)
        if msg and msg["type"] == "message":
            return msg["data"]
        return None
