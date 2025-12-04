import argparse

from mpcsfaas.workers.pull_worker import PullWorker
from mpcsfaas.workers.push_worker import PushWorker


def main():
    parser = argparse.ArgumentParser(description="Run a worker.")

    parser.add_argument(
        "type",
        choices=["pull", "push"]
    )

    # optional positional
    parser.add_argument(
        "num",
        type=int,
        nargs="?",
        default=1
    )

    parser.add_argument(
        "url",
        type=str,
        nargs="?",
        default="tcp://localhost:5555"
    )

    args = parser.parse_args()

    worker_type = args.type
    num = args.num
    url = args.url

    if worker_type == "pull":
        worker = PullWorker(num_procs=num, dispatcher_url=url)

    if worker_type == "push":
        worker = PushWorker(num_procs=num, dispatcher_url=url)

    worker.run()


if __name__ == "__main__":
    main()
