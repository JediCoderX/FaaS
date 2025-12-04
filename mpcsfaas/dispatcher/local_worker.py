import time
import multiprocessing as mp

from .base_dispatcher import BaseDispatcher
from ..workers.executor import execute_fn
from ..serialize import serialize


class LocalWorker(BaseDispatcher):
    def __init__(self, num_procs: int = 1):
        super().__init__()
        self.pool = mp.Pool(processes=num_procs)
        self.futures = {}

    def run(self):
        print("[Local Worker] Running....")
        while True:
            task_id = self._get_new_task()
            if task_id:
                self._handle_task(task_id)
            self._check_futures()
            time.sleep(0.01)

    def _handle_task(self, task_id):
        # System failures
        try:
            task = self._get_task(task_id)
            fxn = task["fxn_payload"]
            params = task["param_payload"]

            self._mark_running(task_id)

            # Client function failures
            future = self.pool.apply_async(
                execute_fn, args=(task_id, fxn, params)
            )
            self.futures[task_id] = future

        except Exception as e:
            self._mark_failed(task_id, serialize(e))

    def _check_futures(self):
        done = []
        for task_id, fut in self.futures.items():
            if fut.ready():
                try:
                    result = fut.get()   # function-level failure happens here
                    self._mark_complete(task_id, result)

                except Exception as e:
                    failure = serialize(e)
                    self._mark_failed(task_id, failure)

                done.append(task_id)

        for task_id in done:
            del self.futures[task_id]
