import time
import requests
from mpcsfaas.serialize import serialize, deserialize

API = "http://localhost:8000"


# Register the function
def register_function(fn):
    """Register any Python function with FaaS."""
    fn_payload = serialize(fn)

    req = {
        "name": fn.__name__,
        "payload": fn_payload
    }

    r = requests.post(f"{API}/register_function", json=req)
    r.raise_for_status()

    function_id = r.json()["function_id"]
    print("Registered function:", fn.__name__, "to", function_id)
    return function_id


# Execute the function
def execute(fn_id, *args, **kwargs):
    # FaaS expects: serialize((args_tuple, kwargs_dict))
    param_payload = serialize((args, kwargs))

    req = {
        "function_id": fn_id,
        "payload": param_payload
    }

    r = requests.post(f"{API}/execute_function", json=req)
    r.raise_for_status()

    task_id = r.json()["task_id"]
    print("Created task:", task_id)
    return task_id


# Get status
def wait_result(task_id):
    while True:
        r = requests.get(f"{API}/status/{task_id}")
        r.raise_for_status()
        status = r.json()["status"]

        print("Status:", status)

        if status in ("COMPLETED", "FAILED"):
            break
        time.sleep(0.2)

    # Fetch result
    r = requests.get(f"{API}/result/{task_id}")
    r.raise_for_status()

    result_ser = r.json()["result"]
    result = deserialize(result_ser)
    return result


# The function to upload
def binary_search(arr, target):
    import time
    lo, hi = 0, len(arr) - 1
    while lo <= hi:
        mid = (lo + hi) // 2
        if arr[mid] == target:
            time.sleep(1)
            return mid
        elif arr[mid] < target:
            lo = mid + 1
        else:
            hi = mid - 1
    return -1


def double(x):
    return x * 2


# Demo
if __name__ == "__main__":
    fn_id = register_function(binary_search)
    task_id = []

    for i in range(6):
        tid = execute(fn_id, [1, 3, 5, 7, 9, 11, 13], 7)
        task_id.append(tid)

    for tid in task_id:
        result = wait_result(tid)
        print(f"\nResult from FaaS: {result}\n")
