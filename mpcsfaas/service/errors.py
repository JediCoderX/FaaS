from fastapi import HTTPException, status


def function_not_found(function_id):
    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=f"Function '{function_id}' not found."
    )


def task_not_found(task_id):
    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=f"task '{task_id}' not found."
    )


def invalid_payload(reason: str):
    raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=f"Invalid payload: {reason}"
    )


def worker_failure(task_id, worker_id=None):
    msg = f"Task '{task_id}' failed due to worker failure."
    if worker_id:
        msg += f" Worker: '{worker_id}'"
    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail=msg
    )


def serialization_error(reason: str):
    raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=f"Serialization error: {reason}"
    )
