import uuid
from ..serialize import serialize, deserialize


def execute_fn(task_id: uuid.UUID, ser_fn: str, ser_params: str):
    try:
        fxn = deserialize(ser_fn)
        args, kwargs = deserialize(ser_params)
        res = fxn(*args, **kwargs)
        return serialize(res)
    except Exception as e:
        return serialize(e)
