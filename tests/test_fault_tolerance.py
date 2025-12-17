import requests
from mpcsfaas.serialize import serialize, deserialize
from util.execute import WorkerFailure
import time
import redis

base_url = "http://127.0.0.1:8000/"

valid_statuses = ["QUEUED", "RUNNING", "COMPLETE", "FAILED"]

def sleep():
    time.sleep(20)
    return "OK"

task_ids = []
status = []

# test funciton execution failure
def test_execution_failure():
    # clear redis before testing
    r = redis.Redis(host="localhost", port=6379, db=0)
    r.flushdb()
    time.sleep(2)

    resp = requests.post(
        base_url + "register_function",
        json={"name": "hello", "payload": serialize(sleep)},
    )
    fn_info = resp.json()
    assert "function_id" in fn_info

    resp = requests.post(
        base_url + "execute_function",
        json={"function_id": fn_info["function_id"], "payload": serialize(((1,), {}))},
    )
    task_id = resp.json()["task_id"]

    time.sleep(1)
    resp = requests.get(f"{base_url}result/{task_id}")
    assert resp.status_code == 200
    assert resp.json()["task_id"] == task_id
    assert resp.json()["status"] == "FAILED"
    assert deserialize(resp.json()["result"]) == "Function execution failed: sleep() takes 0 positional arguments but 1 was given"


def test_worker_failure():
    resp = requests.post(
        base_url + "register_function",
        json={"name": "hello", "payload": serialize(sleep)},
    )
    fn_info = resp.json()
    assert "function_id" in fn_info

    resp = requests.post(
        base_url + "execute_function",
        json={"function_id": fn_info["function_id"], "payload": serialize(((), {})), "timeout":15},
    )
    task_id = resp.json()["task_id"]

    time.sleep(20)
    resp = requests.get(f"{base_url}result/{task_id}")
    assert resp.status_code == 200
    assert resp.json()["task_id"] == task_id
    assert resp.json()["status"] == "FAILED"
    assert deserialize(resp.json()["result"]) == WorkerFailure
