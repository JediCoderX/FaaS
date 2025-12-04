import zmq
import time

from .base_worker import BaseWorker
from ..utils.common import HEARTBEAT_INTERVAL


class PushWorker(BaseWorker):
    def __init__(self, num_procs=1, dispatcher_url: str = "tcp://localhost:5555"):
        super().__init__(num_procs)

        # ZMQ pattern
        ctx = zmq.Context.instance()
        self.sock = ctx.socket(zmq.DEALER)

        self.sock.setsockopt_string(zmq.IDENTITY, self.worker_id)
        self.sock.connect(dispatcher_url)

    def register_with_dispatcher(self):
        # Registration message
        reg = {
            "type": "register",
            "worker_id": self.worker_id,
            "num_procs": self.num_procs,
        }
        self.sock.send_json(reg)    # encode json object and send it

        reply = self.sock.recv_json()
        if reply.get("type") != "registered":
            raise RuntimeError(f"Registration failed: {reply}")

    def run(self):
        self.register_with_dispatcher()
        print(f"[Push Worker] Worker {self.worker_id}] Registered.")

        # Poll socket
        poller = zmq.Poller()
        poller.register(self.sock, zmq.POLLIN)

        last_heartbeat = time.time()

        while True:
            events = dict(poller.poll(timeout=100))
            # Check if socket got message
            if self.sock in events and events[self.sock] & zmq.POLLIN:
                msg = self.sock.recv_json()
                mtype = msg["type"]
                # Actual task
                if mtype == "task":
                    task_id = msg["task_id"]
                    future = self.execute_task_async(msg)
                    self.futures[task_id] = future

                # Shutdown worker
                elif mtype == "shutdown":
                    print(f"[Push Worker] Worker {self.worker_id}] Shutdown.")
                    break

            # Check finished subprocesses task
            self.check_futures()

            now = time.time()
            if now - last_heartbeat >= HEARTBEAT_INTERVAL:
                self._send_heartbeat()
                last_heartbeat = now

    def send_result(self, result_msg):
        result = {
            "type": "result",
            **result_msg
        }
        self.sock.send_json(result)
        print(
            f"[Push Worker] Worker {self.worker_id} sent result for task {result_msg['task_id']}")

    def _send_heartbeat(self):
        heartbeat = {
            "type": "heartbeat",
            "worker_id": self.worker_id,
            "running": list(self.futures.keys()),
        }
        self.sock.send_json(heartbeat)
