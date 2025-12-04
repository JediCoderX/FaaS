import zmq
import time
import threading

from .base_worker import BaseWorker


class PullWorker(BaseWorker):
    def __init__(self, num_procs=1, dispatcher_url: str = "tcp://localhost:5555"):
        super().__init__(num_procs)

        # ZMQ pattern
        ctx = zmq.Context.instance()
        self.sock = ctx.socket(zmq.REQ)
        self.sock.connect(dispatcher_url)

        # Lock for ZMQ socket
        self.lock = threading.Lock()

    def register_with_dispatcher(self):
        # Registration message
        reg = {
            "type": "register",
            "worker_id": self.worker_id,
            "num_procs": self.num_procs,
        }
        with self.lock:
            self.sock.send_json(reg)
            reply = self.sock.recv_json()

        if reply["type"] != "registered":
            raise RuntimeError(f"Registration failed: {reply}")

    def run(self):
        self.register_with_dispatcher()
        print(f"[Pull Worker] Worker {self.worker_id} Registered.")

        while True:
            self.check_futures()    # always check futures

            free_slots = self.num_procs - len(self.futures)
            if free_slots <= 0:
                time.sleep(0.01)
                continue

            req = {
                "type": "request",
                "worker_id": self.worker_id
            }

            with self.lock:
                self.sock.send_json(req)
                reply = self.sock.recv_json()

            mtype = reply["type"]
            if mtype == "task":
                print(f"[Pull Worker] Worker {self.worker_id} Received.")
                task_id = reply["task_id"]
                future = self.execute_task_async(reply)
                self.futures[task_id] = future

            elif mtype == "no_task":
                time.sleep(0.01)
                continue

            elif mtype == "shutdown":
                print(f"[Pull Worker] Worker {self.worker_id} Shutdown.")
                break

            time.sleep(0.01)

    def send_result(self, result_msg):
        result = {
            "type": "result",
            **result_msg
        }

        # Must receive to send again
        with self.lock:
            self.sock.send_json(result)
            print(f"[Pull Worker] Worker {self.worker_id} send result.")
            _ = self.sock.recv_json()       # dummy response
