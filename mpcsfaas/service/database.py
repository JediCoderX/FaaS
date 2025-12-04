# Receives new requests from service.py and implements a queue for the task manager to pull from
# Redis API: https://redis.io/docs/latest/develop/clients/redis-py/
import redis
import os
import time
import json
from ..utils.common import (
    QUEUED, RUNNING, DONE, FAIL,
    FXN_KEY, TASK_KEY, TASK_INDEX_Z, TASKS_CHANNEL,
)
from typing import Iterator

# Getenv not explicitly necessary if already stored as an env var
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))

# Keys / key patterns
# FXN_KEY       = "fxn:{function_id}"         # JSON: { "name": str, "payload": str, "created_ts": float }
# TASK_KEY      = "task:{task_id}"            # JSON: { "task_id": str, "status": str, "fxn_payload": str, "param_payload": str, "result": Optional[str], "created_ts": float, "updated_ts": float }
# TASK_INDEX_Z  = "tasks:created"             # ZSET: score=created_ts, member=task_id


def get_redis() -> redis.Redis:
    """Return a DB for functions, tasks, pub/sub"""
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)  # decode to string from returned bytes automatically


def get_pubsub() -> redis.client.PubSub:
    """creator for the tasks channel (sub side)"""
    r = get_redis()
    ps = r.pubsub()
    ps.subscribe(TASKS_CHANNEL)
    return ps


def save_fxn(function_id: str, name: str, payload: str) -> None:
    """Store serialized function and metadata"""
    r = get_redis()
    doc = {
        "name": name,
        "payload": payload,   # should already be serialized!
        "created_ts": time.time(),
    }
    r.set(FXN_KEY.format(function_id=function_id), json.dumps(doc))


def get_fxn(function_id: str) -> dict:
    """fetch function body & metadata"""
    r = get_redis()
    raw = r.get(FXN_KEY.format(function_id=function_id))
    if not raw:
        raise KeyError(f"function_id not found: {function_id}")
    return json.loads(raw)


def fxn_exists(function_id: str) -> bool:
    """Existence check for a function"""
    r = get_redis()
    return bool(r.exists(FXN_KEY.format(function_id=function_id)))

# Status: QUEUED->RUNNING->SUCCESS/FAILURE


def _now() -> float:
    return time.time()


def create_task(task_id: str, fxn_payload: str, param_payload: str) -> None:
    """write task record with status=QUEUED"""
    r = get_redis()
    ts = _now()
    doc = {
        "task_id": task_id,
        "status": QUEUED,
        # serialized function (from Redis lookup in service)
        "fxn_payload": fxn_payload,
        "param_payload": param_payload,   # serialized params
        # serialized result (or serialized exception)
        "result": None,
        "created_ts": ts,
        "updated_ts": ts,
    }
    r.set(TASK_KEY.format(task_id=task_id), json.dumps(doc))  # store task

    # idex by creation time for iteration
    r.zadd(TASK_INDEX_Z, {task_id: ts})
    # publish to tasks channel so dispatcher can pick it up
    r.publish(TASKS_CHANNEL, task_id)


def update_status(task_id: str, status: str) -> None:
    """Update a task's status"""
    r = get_redis()
    key = TASK_KEY.format(task_id=task_id)
    raw = r.get(key)
    if not raw:
        raise KeyError(f"task_id not found: {task_id}")
    doc = json.loads(raw)
    doc["status"] = status
    doc["updated_ts"] = _now()
    r.set(key, json.dumps(doc))


def save_result(task_id: str, result_payload: str) -> str:
    """Store serialized result"""
    r = get_redis()
    key = TASK_KEY.format(task_id=task_id)
    raw = r.get(key)
    if not raw:
        raise KeyError(f"task_id not found: {task_id}")
    doc = json.loads(raw)
    # serialized object (value or exception)
    doc["result"] = result_payload
    # If worker is writing a result, we assume terminal status is already set by dispatcher,
    # but to be durable, set COMPLETE if not FAILED/RUNNING:
    if doc.get("status") not in (DONE, FAIL):
        doc["status"] = DONE
    doc["updated_ts"] = _now()
    r.set(key, json.dumps(doc))
    return doc["status"]


def get_status(task_id: str) -> str:
    """Get the current status of a task"""
    r = get_redis()
    raw = r.get(TASK_KEY.format(task_id=task_id))
    if not raw:
        raise KeyError(f"task_id not found: {task_id}")
    return json.loads(raw)["status"]


def get_result(task_id: str) -> dict:
    """Get {status, result} for a certain task"""
    r = get_redis()
    raw = r.get(TASK_KEY.format(task_id=task_id))
    if not raw:
        raise KeyError(f"task_id not found: {task_id}")
    doc = json.loads(raw)
    return {"task_id": task_id, "status": doc["status"], "result": doc["result"]}


def iterate_tasks(since_id: str = None) -> Iterator[dict]:
    """
    Returns an iterator of task docs since a certain id (most recent first).
    We keep a ZSET (tasks:created) scored by created_ts. If since_id is provided,
    we start after that task's timestamp; otherwise we return all in reverse chronological
    time order.
    """
    r = get_redis()

    # Determine lower bound (exclusive) on timestamp
    min_score = "-inf"
    if since_id:
        # Get the timestamp (score) for since_id
        score = r.zscore(TASK_INDEX_Z, since_id)
        if score is not None:
            # Return tasks strictly newer than since_id
            min_score = f"({score}"  # exclusive bound

    # Pull in reverse chronological order
    # Use a reasonable page size to avoid huge memory spikes
    start = "+inf"
    page_size = 200
    while True:
        members = r.zrevrangebyscore(
            TASK_INDEX_Z, start, min_score, start=0, num=page_size)
        if not members:
            break
        # Next page upper bound = last member's score (exclusive)
        last_score = None
        pipe = r.pipeline()
        for tid in members:
            pipe.get(TASK_KEY.format(task_id=tid))
        raws = pipe.execute()
        for tid, raw in zip(members, raws):
            if not raw:
                continue
            doc = json.loads(raw)
            yield doc
        # Prepare for next page
        last_score = r.zscore(TASK_INDEX_Z, members[-1])
        if last_score is None:
            break
        start = f"({last_score}"
