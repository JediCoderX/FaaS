class WorkerFailure(Exception):
    """
    A worker failed during a function execution,
    or failed to complete the function execution within the specified deadline.
    """
    pass
