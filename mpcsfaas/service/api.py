import uuid
from fastapi import APIRouter
from . import database
from .models import (
    RegisterFn,
    RegisterFnRep,
    ExecuteFnReq,
    ExecuteFnRep,
    TaskStatusRep,
    TaskResultRep,
)
from .errors import (
    function_not_found,
    task_not_found,
    invalid_payload,
    serialization_error,
)
from ..serialize import deserialize

router = APIRouter()


# Register function
@router.post("/register_function", response_model=RegisterFnRep)
def register_function(req: RegisterFn) -> RegisterFnRep:
    try:
        try:
            deserialize(req.payload)
        except Exception as e:
            raise invalid_payload(str(e))
        function_id = str(uuid.uuid4())
        database.save_fxn(
            function_id=function_id,
            name=req.name,
            payload=req.payload
        )
        return RegisterFnRep(function_id=function_id)
    except Exception as e:
        raise serialization_error(str(e))


# Execute function (create task)
@router.post("/execute_function", response_model=ExecuteFnRep)
def execute_function(req: ExecuteFnReq) -> ExecuteFnRep:
    function_id = str(req.function_id)

    if not database.fxn_exists(function_id):
        function_not_found(function_id)

    try:
        fxn_doc = database.get_fxn(function_id)
        fxn_payload = fxn_doc["payload"]
    except KeyError:
        function_not_found(function_id)
    except Exception as e:
        serialization_error(str(e))

    try:
        task_id = str(uuid.uuid4())
        database.create_task(
            task_id=task_id,
            fxn_payload=fxn_payload,
            param_payload=req.payload
        )
        return ExecuteFnRep(task_id=task_id)
    except Exception as e:
        invalid_payload(str(e))


# Task status
@router.get("/status/{task_id}", response_model=TaskStatusRep)
def get_status(task_id: str) -> TaskStatusRep:
    try:
        status = database.get_status(task_id)
        return TaskStatusRep(task_id=task_id, status=status)
    except KeyError:
        task_not_found(task_id)
    except Exception as e:
        raise invalid_payload(str(e))


# Task result
@router.get("/result/{task_id}", response_model=TaskResultRep)
def get_result(task_id: str) -> TaskResultRep:
    try:
        doc = database.get_result(task_id)
        return TaskResultRep(
            task_id=doc["task_id"],
            status=doc["status"],
            result=doc["result"]
        )
    except KeyError:
        task_not_found(task_id)
    except Exception as e:
        raise invalid_payload(str(e))
