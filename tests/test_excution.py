import requests
from mpcsfaas.serialize import serialize, deserialize
import time
import redis
base_url = "http://127.0.0.1:8000/"

valid_statuses = ["QUEUED", "RUNNING", "COMPLETE", "FAILED"]

def sleep():
    time.sleep(5)
    return "OK"


def fib(n):
    def fib_rec(n):
        if n < 2:
            return n
        return fib_rec(n - 1) + fib_rec(n - 2)
    return fib_rec(n)


class sample_class:
    def __init__(self):
        self.x = 1
        self.y = 2

def return_obj():
    class sample_class:
        def __init__(self):
            self.x = 1
            self.y = 2

    return sample_class()

task_ids = []
status = []
# test execution status - queued

def test_queued():
    r = redis.Redis(host="localhost", port=6379, db=0)
    r.flushdb()
    time.sleep(2)

    resp = requests.post(
        base_url + "register_function",
        json={"name": "hello", "payload": serialize(sleep)},
    )
    fn_info = resp.json()
    assert "function_id" in fn_info
    print(resp.json())
    time.sleep(1)

    for _ in range(5):
        resp = requests.post(
            base_url + "execute_function",
            json={"function_id": fn_info["function_id"], "payload": serialize(((), {}))},
        )

        print(resp.json())
        assert resp.status_code == 200 or resp.status_code == 201
        assert "task_id" in resp.json()

        task_id = resp.json()["task_id"]
        
        task_ids.append(task_id)

    time.sleep(3)
    for task_id in task_ids:
        resp = requests.get(f"{base_url}status/{task_id}")
        print(resp.json())
        assert resp.status_code == 200
        assert resp.json()["task_id"] == task_id
        status.append(resp.json()["status"])

    assert "QUEUED" in status
    assert "COMPLETE" not in status
    assert "FAILED" not in status

# test execution status - running
def test_running():
    assert "RUNNING" in status
    assert "COMPLETE" not in status
    assert "FAILED" not in status

    time.sleep(4)
    status2 = []
    for task_id in task_ids:
        resp = requests.get(f"{base_url}status/{task_id}")
        print(resp.json())
        assert resp.status_code == 200
        assert resp.json()["task_id"] == task_id

        status2.append(resp.json()["status"])
    
    assert "COMPLETE" in status2
    assert "RUNNING" in status2
    assert "QUEUED" not in status2
    assert "FAILED" not in status2

# test execution status - complete
def test_complete():
    time.sleep(6)
    status = []
    for task_id in task_ids:
        resp = requests.get(f"{base_url}status/{task_id}")
        print(resp.json())
        assert resp.status_code == 200
        assert resp.json()["task_id"] == task_id

        status.append(resp.json()["status"])
    
    assert "COMPLETE" in status
    assert "RUNNING" not in status
    assert "QUEUED" not in status
    assert "FAILED" not in status

# test calculation result
def test_execute_fib():
    resp = requests.post(
        base_url + "register_function",
        json={"name": "hello", "payload": serialize(fib)},
    )
    fn_info = resp.json()
    assert "function_id" in fn_info

    resp = requests.post(
        base_url + "execute_function",
        json={"function_id": fn_info["function_id"], "payload": serialize(((20,), {}))},
    )
    task_id = resp.json()["task_id"]

    time.sleep(2)
    resp = requests.get(f"{base_url}result/{task_id}")
    assert resp.status_code == 200
    assert resp.json()["task_id"] == task_id
    assert deserialize(resp.json()["result"]) == 6765



# test object result
def test_obj_result():
    resp = requests.post(
        base_url + "register_function",
        json={"name": "hello", "payload": serialize(return_obj)},
    )
    fn_info = resp.json()
    assert "function_id" in fn_info

    resp = requests.post(
        base_url + "execute_function",
        json={"function_id": fn_info["function_id"], "payload": serialize(((), {}))},
    )
    task_id = resp.json()["task_id"]

    time.sleep(1)
    resp = requests.get(f"{base_url}result/{task_id}")
    assert resp.status_code == 200
    assert resp.json()["task_id"] == task_id
    assert deserialize(resp.json()["result"]).x == sample_class().x
    assert deserialize(resp.json()["result"]).y == sample_class().y
