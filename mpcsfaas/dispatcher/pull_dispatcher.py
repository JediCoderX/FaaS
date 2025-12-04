import zmq
import json
import time
from collections import deque

from .base_dispatcher import BaseDispatcher
from .exceptions import WorkerFailure
from ..serialize import serialize
from ..utils.common import DONE, FAIL, DEADLINE


class PullDispatcher(BaseDispatcher):
    def __init__(self, port: int = 5555):
        super().__init__()

        # ZMQ pattern
        ctx = zmq.Context.instance()
        self.sock = ctx.socket(zmq.REP)

        bind_url = f"tcp://*:{port}"
        self.sock.bind(bind_url)

        # Track tasks
        self.pending_tasks = deque()
        self.running_tasks = {}     # task_id : start time

    def run(self):
        print("[PullDispatcher] Running...")
        while True:
            task_id = self._get_new_task()
            if task_id:
                self._handle_task(task_id)
            self._receive_message()
            self._check_deadlines()

            time.sleep(0.01)

    # Get task record from Redis and queue it
    def _handle_task(self, task_id):
        task = self._get_task(task_id)
        self.pending_tasks.append(task)

    def _receive_message(self):
        try:
            msg = self.sock.recv_json(flags=zmq.NOBLOCK)
        except zmq.Again:
            return  # no message in this cycle

        mtype = msg["type"]

        # Handle message type
        if mtype == "register":
            reply = self._handle_register()
        elif mtype == "request":
            reply = self._handle_request()
        elif mtype == "result":
            reply = self._handle_result(msg)

        self.sock.send_json(reply)

    def _handle_register(self):
        return {"type": "registered"}

    def _handle_request(self):
        if self.pending_tasks:
            task = self.pending_tasks.popleft()
            task_id = task["task_id"]
            print(f"[Pull Dispatcher] Sending task {task_id} to worker")

            self._mark_running(task_id)     # Mark task as RUNNING
            self.running_tasks[task_id] = time.time()   # deadline timer

            return {
                "type": "task",
                **task
            }

        else:
            return {
                "type": "no_task"
            }

    def _handle_result(self, msg):
        task_id = msg["task_id"]
        status = msg["status"]
        result = msg["result_payload"]

        # Remove timestamp
        if task_id not in self.running_tasks:
            return {}       # deadline is exceeded
        self.running_tasks.pop(task_id, None)

        if status == DONE:
            self._mark_complete(task_id, result)
        elif status == FAIL:
            self._mark_failed(task_id, result)

        return {}   # dummy reply

    def _check_deadlines(self):
        end = time.time()
        expired = []

        for task_id, start in self.running_tasks.items():
            if end - start > DEADLINE:
                expired.append(task_id)

        for task_id in expired:
            failure = WorkerFailure(f"Task {task_id} exceeded deadline")
            self._mark_failed(task_id, serialize(failure))
            print(f"[Pull Dispatcher] Deadline exceeded for task {task_id}")
            self.running_tasks.pop(task_id, None)
