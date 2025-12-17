import zmq
import sys
import uuid
import threading
import json
import signal
import time
from multiprocessing import Process
from util.execute import execute_fn
from util.helpers import serialize, deserialize


USAGE = """
Usage: python3 push_worker.py <num_worker_processors> <dispatcher url>
<num_worker_processors> : Number of worker processes
<dispatcher url>        : URL of the dispatcher (e.g., tcp://localhost:5555)
"""

# ========== Global shutdown flag ==========
SHUTDOWN = False


def handle_signal(signum, frame):
    """
    Catch Ctrl+C / kill and trigger graceful shutdown.
    """
    global SHUTDOWN
    SHUTDOWN = True
    print("\n[PushWorker] Caught shutdown signal, stopping workers...")


# Register signal handlers in main process
signal.signal(signal.SIGINT, handle_signal)
signal.signal(signal.SIGTERM, handle_signal)


#  ================ Worker PROCESS LOGIC  ==================
def worker_process(dispatcher_url: str):
    global SHUTDOWN

    time_out = 200  # ms

    ctx = zmq.Context()
    dealer = ctx.socket(zmq.DEALER)
    worker_uuid = f"worker-{uuid.uuid4()}".encode()
    dealer.setsockopt(zmq.IDENTITY, worker_uuid)
    dealer.connect(dispatcher_url)

    register_msg = serialize({"type": "register_worker"}).encode()
    dealer.send_multipart([b"", register_msg])
    print(f"[Worker {worker_uuid}] Sent registration.")

    # -------- Heartbeat thread ----------
    def heartbeat_sender():
        while not SHUTDOWN:
            try:
                hb = serialize({"type": "heartbeat"}).encode()
                dealer.send_multipart([b"", hb])
            except Exception as e:
                print(f"[Worker {worker_uuid}] Heartbeat error: {e}")
                break
            time.sleep(time_out / 1000)

    hb_thread = threading.Thread(target=heartbeat_sender, daemon=True)
    hb_thread.start()

    # -------- Main loop ----------
    try:
        while not SHUTDOWN:
            try:
                # 200ms timeout to check SHUTDOWN regularly
                if dealer.poll(timeout=time_out) == 0:
                    continue

                frames = dealer.recv_multipart()
                payload = frames[-1]
                msg = deserialize(payload.decode())
                
                if msg.get("type") != "new_task":
                    continue

                # No task
                task = msg.get("task")
                if task is None:
                    time.sleep(0.01)
                    continue

                task = deserialize(task)

                # Execute
                task_id, status, result = execute_fn(
                    task["task_id"],
                    task["fn_payload"],
                    task["param_payload"]
                )

                # Send back result
                result_payload = serialize({
                    "type": "task_result",
                    "task_id": task_id,
                    "fn_payload": task["fn_payload"],
                    "param_payload": task["param_payload"],
                    "status": status,
                    "result": result
                }).encode()

                dealer.send_multipart([b"", result_payload])

                print(f"[Worker {worker_uuid}] Finished task {task_id}")

            except zmq.ZMQError as z:
                print(f"[Worker {worker_uuid}] ZMQ Error: {z}")
                break
            except Exception as e:
                print(f"[Worker {worker_uuid}] Error: {e}")
                continue

    finally:
        print(f"[Worker {worker_uuid}] Shutting down...")
        try:
            dealer.close(0)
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
    print(f"[PushWorker] Starting {num_worker_processors} worker processes...")

    for _ in range(num_worker_processors):
        p = Process(target=worker_process, args=(dispatcher_url,))
        p.start()
        procs.append(p)

    # -------- Wait + graceful shutdown --------
    try:
        while not SHUTDOWN:
            time.sleep(0.2)

    except KeyboardInterrupt:
        pass

    print("[PushWorker] Terminating worker processes...")

    for p in procs:
        if p.is_alive():
            p.terminate()
            p.join(timeout=1)
            if p.is_alive():
                p.kill()

    print("[PushWorker] All workers stopped. Bye.")


if __name__ == "__main__":
    main()
