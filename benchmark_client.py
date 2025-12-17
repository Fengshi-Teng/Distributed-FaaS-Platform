import time
import requests
import subprocess
import redis
import signal
import sys
import matplotlib.pyplot as plt
from concurrent.futures import ThreadPoolExecutor, as_completed
from util.helpers import serialize, deserialize


base_url = "http://127.0.0.1:8000/"
redis_client = redis.Redis(host="localhost", port=6379, db=0, decode_responses=True)

dispatcher = None
worker_proc = None
SHUTDOWN = False

# ===== Catch Ctrl+C / SIGTERM =====
def handle_signal(signum, frame):
    global SHUTDOWN, dispatcher, worker_proc
    SHUTDOWN = True
    print("\n[Client] Caught shutdown signal, cleaning up...")

    # stop dispatcher
    if dispatcher is not None:
        try:
            redis_client.publish("Tasks", "__SHUTDOWN__")
        except:
            pass
        try:
            dispatcher.terminate()
            dispatcher.wait(timeout=2)
        except:
            dispatcher.kill()

    # stop worker
    if worker_proc is not None:
        try:
            worker_proc.terminate()
            worker_proc.wait(timeout=2)
        except:
            worker_proc.kill()

    print("[Client] Cleanup complete.")
    sys.exit(0)

signal.signal(signal.SIGINT, handle_signal)
signal.signal(signal.SIGTERM, handle_signal)

# ===== test functions =====
def no_op():
    return "FINISHED"

def sleep():
    import time
    time.sleep(2)
    return "OK"

# ===== start dispatcher =====
def start_dispatcher(mode, num_workers, port=5678):
    cmd = [
        "python3", "task_dispatcher.py",
        "-m", mode,
        "-p", str(port),
        "-w", str(num_workers)
    ]
    return subprocess.Popen(cmd)

def start_worker(mode, num_workers, port=5678):
    cmd = [
        "python3", f"{mode}_worker.py",
        str(num_workers),
        f"tcp://localhost:{port}"
    ]
    return subprocess.Popen(cmd)

# ===== poll redis using GET + deserialize (same as latest test_client) =====
def poll_task(task_id):
    while not SHUTDOWN:
        try:
            raw = redis_client.get(str(task_id))
            if raw:
                task = deserialize(raw)
                status = task.get("status")
                if status in ("COMPLETE", "FAILED"):
                    return status
        except Exception:
            time.sleep(0.01)
            continue

        time.sleep(0.01)

# ===== run a test =====
def test(num_tasks, func, records):
    if SHUTDOWN:
        return

    # register function
    resp = requests.post(
        base_url + "register_function",
        json={"name": func.__name__, "payload": serialize(func)},
    )
    function_id = resp.json()["function_id"]

    test_tasks = []
    submit_time = {}

    # start global stopwatch
    t0 = time.time()

    # submit tasks
    for _ in range(num_tasks):
        if SHUTDOWN:
            return

        resp = requests.post(
            base_url + "execute_function",
            json={"function_id": function_id, "payload": serialize(((), {}))}
        )
        task_id = resp.json()["task_id"]

        submit_time[task_id] = time.time()
        test_tasks.append(task_id)

    # ---- Concurrent polling ----
    latencies = []

    with ThreadPoolExecutor(max_workers=32) as executor:
        future_map = {
            executor.submit(poll_task, task_id): task_id
            for task_id in test_tasks
        }

        # wait for all tasks to finish
        for future in as_completed(future_map):
            task_id = future_map[future]
            future.result()  # ignore returned status
            latencies.append(time.time() - submit_time[task_id])

    # ---- After ALL tasks finished ----
    total_time = time.time() - t0
    avg_latency = sum(latencies) / len(latencies)

    records["total_time"].append(total_time)
    records["avg_latency"].append(avg_latency)

    print("Average latency:", avg_latency)
    print("Total time:", total_time)


# ===== analysis =====
import matplotlib.pyplot as plt
def plot_noop_overhead(records, workers=[1,2,3,4]):
    pull_oh = []
    push_oh = []

    for i in range(len(workers)):
        base = records["local"]["no_op"]["avg_latency"][i]
        pull_oh.append(records["pull"]["no_op"]["avg_latency"][i] - base)
        push_oh.append(records["push"]["no_op"]["avg_latency"][i] - base)

    plt.figure(figsize=(8,5))
    plt.plot(workers, pull_oh, marker='o', label="pull - local")
    plt.plot(workers, push_oh, marker='o', label="push - local")

    plt.title("No-op Latency Overhead (Pull/Push minus Local)")
    plt.xlabel("Workers")
    plt.ylabel("Latency Overhead (s)")
    plt.grid(True)
    plt.legend()
    plt.tight_layout()
    plt.savefig("performance_results/noop_overhead.png")
    print("Saved noop_overhead.png")


def plot_sleep_overhead(records, workers=[1,2,4,6,8,10]):
    pull_oh = []
    push_oh = []

    for i in range(len(workers)):
        base = records["local"]["sleep"]["avg_latency"][i]
        pull_oh.append(records["pull"]["sleep"]["avg_latency"][i] - base)
        push_oh.append(records["push"]["sleep"]["avg_latency"][i] - base)

    plt.figure(figsize=(8,5))
    plt.plot(workers, pull_oh, marker='o', label="pull - local")
    plt.plot(workers, push_oh, marker='o', label="push - local")

    plt.title("Sleep Latency Overhead (Pull/Push minus Local)")
    plt.xlabel("Workers")
    plt.ylabel("Latency Overhead (s)")
    plt.grid(True)
    plt.legend()
    plt.tight_layout()
    plt.savefig("performance_results/sleep_overhead.png")
    print("Saved sleep_overhead.png")


def plot_sleep_scaling_latency(records, workers=[1,2,4,6,8,10]):
    pull_lat = records["pull"]["sleep"]["avg_latency"]
    push_lat = records["push"]["sleep"]["avg_latency"]

    plt.figure(figsize=(8,5))
    plt.plot(workers, pull_lat, marker='o', label="pull latency")
    plt.plot(workers, push_lat, marker='o', label="push latency")

    plt.title("Sleep Scaling: Latency")
    plt.xlabel("Workers")
    plt.ylabel("Latency (s)")
    plt.grid(True)
    plt.legend()
    plt.tight_layout()
    plt.savefig("performance_results/sleep_scaling_latency.png")
    print("Saved sleep_scaling_latency.png")


def plot_sleep_scaling_total_time(records, workers=[1,2,4,6,8,10]):
    pull_tt = records["pull"]["sleep"]["total_time"]
    push_tt = records["push"]["sleep"]["total_time"]

    plt.figure(figsize=(8,5))
    plt.plot(workers, pull_tt, marker='s', label="pull total time")
    plt.plot(workers, push_tt, marker='s', label="push total time")

    plt.title("Sleep Scaling: Total Time")
    plt.xlabel("Workers")
    plt.ylabel("Total Time (s)")
    plt.grid(True)
    plt.legend()
    plt.tight_layout()
    plt.savefig("performance_results/sleep_scaling_total_time.png")
    print("Saved sleep_scaling_total_time.png")


def compute_throughput(records, tasks_per_worker=5, workers=[1,2,4,6,8,10]):
    def tp(mode, workload):
        t = []
        for i, w in enumerate(workers):
            total_tasks = w * tasks_per_worker
            total_time = records[mode][workload]["total_time"][i]
            t.append(total_tasks / total_time)
        return t

    throughput = {
        "no_op": {
            "pull": tp("pull", "no_op"),
            "push": tp("push", "no_op")
        },
        "sleep": {
            "pull": tp("pull", "sleep"),
            "push": tp("push", "sleep")
        }
    }
    return throughput


# ===== main =====
def main():
    global dispatcher, worker_proc

    worker_list = [1, 2, 4, 6, 8, 10]

    records = {
        "local": {"no_op": {"total_time": [], "avg_latency": []},
                  "sleep": {"total_time": [], "avg_latency": []}},
        "pull":  {"no_op": {"total_time": [], "avg_latency": []},
                  "sleep": {"total_time": [], "avg_latency": []}},
        "push":  {"no_op": {"total_time": [], "avg_latency": []},
                  "sleep": {"total_time": [], "avg_latency": []}},
    }

    for mode in ["local", "pull", "push"]:   # extend to push/pull as needed
        if SHUTDOWN:
            break

        for workers in worker_list:
            if SHUTDOWN:
                break

            num_tasks = 5 * workers
            print(f"[RUN] mode={mode}, workers={workers}, tasks={num_tasks}")

            redis_client.flushall()

            dispatcher = start_dispatcher(mode, workers)

            worker_proc = None
            if mode != "local":
                worker_proc = start_worker(mode, workers)

            time.sleep(1)

            test(num_tasks, no_op, records[mode]["no_op"])
            test(num_tasks, sleep, records[mode]["sleep"])

            redis_client.publish("Tasks", "__SHUTDOWN__")

            if dispatcher:
                try:
                    dispatcher.terminate()
                    dispatcher.wait(timeout=2)
                except:
                    dispatcher.kill()

            if worker_proc:
                try:
                    worker_proc.terminate()
                    worker_proc.wait(timeout=2)
                except:
                    worker_proc.kill()
            time.sleep(1)

    print("\n=== Final Records ===")
    print(records)

    plot_noop_overhead(records)
    plot_sleep_overhead(records)

    plot_sleep_scaling_latency(records)
    plot_sleep_scaling_total_time(records)

    tp = compute_throughput(records)
    print(tp)

if __name__ == "__main__":
    main()
