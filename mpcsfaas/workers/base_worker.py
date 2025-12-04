# Base functions that are common to both push and pull workers

from abc import ABC, abstractmethod  # Abstract Base Method Declaration
from ..utils.common import DONE, FAIL
from .executor import execute_fn
from ..serialize import serialize
from typing import Any
import uuid
import multiprocessing as mp


class BaseWorker(ABC):

    def __init__(self, num_procs: int = 1):
        self.worker_id = str(uuid.uuid4())
        self.num_procs = num_procs
        self.pool = mp.Pool(processes=num_procs)

        # Track running tasks
        self.futures = {}   # task_id : future

    # Send registration message to dispatcher.
    @abstractmethod
    def register_with_dispatcher(self) -> None:
        pass

    # Main Worker Loop
    @abstractmethod
    def run(self):
        """
        Lifecycle:

            self.register_with_dispatcher()

            while True:
                task = self.receive_task()
                result = self._execute_task(task)
                self.send_result(result)

        Pull and Push have different ZMQ socket behaviors.
        """
        pass

    # @abstractmethod
    # def receive_task(self):
    #     pass

    # # Send result message back to dispatcher.
    # @abstractmethod
    # def send_result(self, result_msg: dict[str, Any]):
    #     pass

    def execute_task_async(self, task_data):
        task_id = task_data.get("task_id")
        fxn_payload = task_data.get("fxn_payload")
        param_payload = task_data.get("param_payload")

        future = self.pool.apply_async(
            execute_fn, args=(task_id, fxn_payload, param_payload)
        )

        return future

    def check_futures(self):
        done = []
        for tid, fut in self.futures.items():
            if fut.ready():
                try:
                    res = fut.get()
                    status = DONE
                except Exception as e:
                    res = serialize(e)
                    status = FAIL

                msg = {
                    "worker_id": self.worker_id,
                    "task_id": tid,
                    "status": status,
                    "result_payload": res
                }

                self.send_result(msg)
                done.append(tid)

        for tid in done:
            del self.futures[tid]
