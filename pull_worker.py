# pull_worker.py
# Usage: python3 pull_worker.py <num_worker_processors> <dispatcher url>

import zmq
import sys
import uuid
import signal
import time
from time import sleep
from multiprocessing import Process, Event
from util.execute import execute_fn, register
from util.helpers import serialize, deserialize

USAGE = """
Usage: python3 pull_worker.py <num_worker_processors> <dispatcher url>
<num_worker_processors> : Number of worker processes
<dispatcher url>        : URL of the dispatcher (e.g., tcp://localhost:5555)
"""

# ========= Global shutdown flag (multiprocessing-shared) ===========
SHUTDOWN = Event()


def handle_signal(signum, frame):
    SHUTDOWN.set()
    print("\n[PullWorker] Caught shutdown signal, stopping workers...")

signal.signal(signal.SIGINT, handle_signal)
signal.signal(signal.SIGTERM, handle_signal)

# ===================== Worker PROCESS LOGIC  =======================
def fetch_task(socket, timeout: float):
    if SHUTDOWN.is_set():
        return None

    payload = serialize({"type": "request_task"}).encode()

    try:
        socket.send_multipart([b"", payload])
    except zmq.ZMQError:
        return None

    if socket.poll(timeout=int(timeout * 1000)) == 0:
        return None

    try:
        frames = socket.recv_multipart()
    except zmq.ZMQError:
        return None

    msg = deserialize(frames[-1].decode())
    task = msg.get("task")

    return deserialize(task) if task else None


def worker_process(dispatcher_url: str):

    ctx = zmq.Context()
    socket = ctx.socket(zmq.REQ)
    socket.connect(dispatcher_url)

    try:
        register(socket)
    except Exception as e:
        print(f"[PullWorker] Failed to register: {e}")
        SHUTDOWN.set()

    try:
        while not SHUTDOWN.is_set():

            task = fetch_task(socket, timeout=0.2)
            if task is None:
                continue

            task_id, status, result = execute_fn(
                task["task_id"],
                task["fn_payload"],
                task["param_payload"]
            )

            msg = {
                "type": "task_result",
                "task_id": task_id,
                "fn_payload": task["fn_payload"],
                "param_payload": task["param_payload"],
                "status": status,
                "result": result,
            }
            payload = serialize(msg).encode()

            try:
                socket.send_multipart([b"", payload])
            except zmq.ZMQError:
                break

            if socket.poll(timeout=500) > 0:
                try:
                    _ = socket.recv_multipart()
                except zmq.ZMQError:
                    break
            else:
                print("[PullWorker] No ACK received, exiting...")
                break

    except Exception as e:
        print(f"[PullWorker] Worker error: {e}")

    finally:
        print("[PullWorker] Worker shutting down...")

        try:
            socket.setsockopt(zmq.LINGER, 0)
        except:
            pass

        try:
            socket.close()
        except:
            pass

        try:
            ctx.term()
        except:
            pass

# ==========   MAIN PROCESS LOGIC (spawn workers)  ===============
def main():
    if len(sys.argv) != 3:
        print(USAGE)
        sys.exit(1)

    num_worker_processors = int(sys.argv[1])
    dispatcher_url = sys.argv[2]

    procs = []
    print(f"[PullWorker] Starting {num_worker_processors} worker processes...")

    for _ in range(num_worker_processors):
        p = Process(target=worker_process, args=(dispatcher_url,))
        p.start()
        procs.append(p)

    try:
        while not SHUTDOWN.is_set():
            time.sleep(0.2)
    except KeyboardInterrupt:
        SHUTDOWN.set()

    time.sleep(0.5)
    print("[PullWorker] Terminating worker processes...")

    for p in procs:
        if p.is_alive():
            p.terminate()
            p.join(timeout=1)
            if p.is_alive():
                p.kill()

    print("[PullWorker] All workers stopped. Bye.")


if __name__ == "__main__":
    main()
