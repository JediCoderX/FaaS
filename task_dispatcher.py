# Task Dispatcher
# Pull requests from the database and use a ZMQ to manage worker execution of these functions
# Provide a way for pull workers to request a new task when the pull worker is finished with their current job
import argparse
from mpcsfaas.dispatcher.local_worker import LocalWorker
from mpcsfaas.dispatcher.pull_dispatcher import PullDispatcher
from mpcsfaas.dispatcher.push_dispatcher import PushDispatcher


def parse():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "-m", "--mode", choices=["local", "pull", "push"], help="Dispatcher Mode"
    )

    parser.add_argument(
        "-p", "--port", type=int, help="Port number (only for push and pull mode)"
    )

    parser.add_argument(
        "-w", "--workers", type=int, default=4, help="Number of worker processes (only for local mode)"
    )
    return parser.parse_args()


def main():
    args = parse()
    mode = args.mode
    port = args.port
    print(f"Starting dispatcher mode {mode}")

    if mode == "local":
        dispatcher = LocalWorker(num_procs=args.workers)

    elif mode == "pull":
        dispatcher = PullDispatcher(port) if port else PullDispatcher()

    elif mode == "push":
        dispatcher = PushDispatcher(port) if port else PushDispatcher()

    dispatcher.run()


if __name__ == "__main__":
    main()
