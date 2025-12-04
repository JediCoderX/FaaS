import zmq
import json
import time
from collections import deque

from .base_dispatcher import BaseDispatcher
from .exceptions import WorkerFailure
from ..serialize import serialize
from ..utils.common import DONE, FAIL, HEARTBEAT_TIMEOUT
# Assign task could take a lot of time if scale to much more workers and processes
# Could be optimize by using threading to separate worker message, scheduler and check worker's life


class PushDispatcher(BaseDispatcher):
    def __init__(self, port: int = 5555):
        super().__init__()

        # ZMQ pattern
        ctx = zmq.Context.instance()
        self.sock = ctx.socket(zmq.ROUTER)

        bind_url = f"tcp://*:{port}"
        self.sock.bind(bind_url)

        # Worker registration
        self.workers = {}  # worker_id : info

        # Track tasks and workers
        self.pending_tasks = deque()

    def run(self):
        print("[Push Dispatcher] Running...")
        while True:
            task_id = self._get_new_task()
            if task_id:
                self._handle_task(task_id)

            self._poll_workers()
            self._assign_task()
            self._check_dead_workers()

    # Get task record from Redis and queue it
    def _handle_task(self, task_id):
        task = self._get_task(task_id)
        self.pending_tasks.append(task)

    # Poll ZMQ for worker messages
    def _poll_workers(self):
        try:
            ident, msg = self.sock.recv_multipart(flags=zmq.NOBLOCK)
            msg = self._decode_json(msg)
        except zmq.Again:
            return  # no message in this cycle

        mtype = msg["type"]
        worker_id = msg["worker_id"]

        # Handle message type
        if mtype == "register":
            self._handle_register(worker_id, ident, msg)
        elif mtype == "heartbeat":
            self._handle_heartbeat(worker_id, msg)
        elif mtype == "result":
            self._handle_result(worker_id, msg)

    # Resgistered once
    def _handle_register(self, worker_id, ident, msg):
        self.workers[worker_id] = {
            "ident": ident,
            "num_procs": msg["num_procs"],
            "running": set(),
            "last_seen": time.time()
        }

        reply = {"type": "registered"}
        self.sock.send_multipart([ident, self._encode_json(reply)])

    # Heartbeat sent from workers
    def _handle_heartbeat(self, worker_id, msg):
        if worker_id not in self.workers:
            return
        worker = self.workers[worker_id]
        worker["running"] = set(msg["running"])
        worker["last_seen"] = time.time()

    # Result sent from workers
    def _handle_result(self, worker_id, msg):
        task_id = msg["task_id"]

        # Remove task from worker's running set
        if worker_id in self.workers:
            self.workers[worker_id]["running"].discard(task_id)
        if msg["status"] == DONE:
            self._mark_complete(task_id, msg["result_payload"])
        elif msg["status"] == FAIL:
            self._mark_failed(task_id, msg["result_payload"])
        print(f"[Push Dispatcher] Task {task_id} done by {worker_id}")

    # Assign tasks to workers
    def _assign_task(self):
        # Workers with free slots
        candidates = [worker_id for worker_id, info in self.workers.items()
                      if len(info["running"]) < info["num_procs"]]
        while self.pending_tasks:

            # No worker has free slots
            if not candidates:
                break

            # Pick worker holds least tasks
            worker_id = min(
                candidates,
                key=lambda wid: len(self.workers[wid]["running"])
            )
            info = self.workers[worker_id]

            # Pick task to send to worker
            task = self.pending_tasks.popleft()
            task_id = task["task_id"]

            self._mark_running(task_id)     # mark RUNNING in Redis
            info["running"].add(task_id)    # update tasks this worker holds

            if len(info["running"]) == info["num_procs"]:
                candidates.remove(worker_id)

            # Send task to worker
            msg = {"type": "task", **task}
            self.sock.send_multipart([info["ident"], self._encode_json(msg)])

            print(
                f"[Push Dispatcher] Sent task {task_id} to worker {worker_id}")

    # Detect dead workers
    def _check_dead_workers(self):
        now = time.time()
        dead = []

        for worker_id, info in self.workers.items():
            if now - info["last_seen"] > HEARTBEAT_TIMEOUT:
                print(
                    f"[Push Dispatcher] Worker {worker_id} DEAD (missed heartbeat)")
                dead.append(worker_id)

        for worker_id in dead:
            lost_tasks = self.workers[worker_id]["running"]
            for task_id in lost_tasks:
                failure = WorkerFailure(
                    f"Worker {worker_id} died while executing task {task_id}")
                self._mark_failed(task_id, serialize(failure))
                print(
                    f"[Push Dispatcher] Marked task {task_id} as WorkerFailure")
            del self.workers[worker_id]

    # Helpers for encode and decode json
    def _encode_json(self, obj):
        return json.dumps(obj).encode()

    def _decode_json(self, b):
        return json.loads(b.decode())
