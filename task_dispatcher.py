"""
TODO: Documentation for task_dispatcher.py

Fengshi Teng
Nov16, 2025
"""

import time
import redis
import argparse
import zmq
import multiprocessing
import threading
from util.execute import retrieve_task, update_task_status, execute_and_update, WorkerFailure
from util.helpers import serialize, deserialize

redis_client = redis.Redis(host='localhost', port=6379, db=0)

# 1. QUEUED: task is created and stored in the database
# 2. RUNNING: task has been sent to a worker
# 3. COMPLETE: task has completed execution successfully
# 4. FAILED: task has completed running unsuccessfully


USAGE = """
Usage: python3 task_dispatcher.py -m [local/pull/push] -p <port> -w <num_worker_processors>
-m : Mode of operation: local, push, pull
-p : Port number (only for push/pull modes)
-w : Number of worker processors (only for local mode)
"""

# -------------------- dispatcher modes --------------------
def local(num_workers: int):
    pubsub = redis_client.pubsub()
    pubsub.subscribe("Tasks")
    pool = multiprocessing.Pool(processes=num_workers)

    print("Local dispatcher started. Press Ctrl+C to stop.")

    try:
        for message in pubsub.listen():
            if message["type"] != "message":
                continue

            try:
                raw = message["data"]
                if isinstance(raw, bytes):
                    task_id = raw.decode()
                else:
                    task_id = raw

                print(f"Received task ID: {task_id}")

                # graceful shutdown signal
                if task_id == "__SHUTDOWN__":
                    print("Received SHUTDOWN signal.")
                    break

                # retrieve task
                task, msg = retrieve_task(task_id)
                if task is None:
                    print(msg)
                    continue

                func_body = task["fn_payload"]
                param_payload = task["param_payload"]

                update_task_status(task_id, func_body, param_payload,
                                   "RUNNING", None)

                # launch new task
                print("Task launched.")
                pool.apply_async(
                    execute_and_update,
                    args=(task_id, func_body, param_payload)
                )

            except Exception as e:
                print(f"Error processing task: {str(e)}")
                continue

    except KeyboardInterrupt:
        print("\nKeyboardInterrupt detected. Shutting down gracefully...")

    finally:
        # Stop the pubsub listener
        try:
            pubsub.close()
            print("Closed Redis pubsub.")
        except:
            pass

        # Stop worker pool
        pool.terminate()
        pool.join()
        print("Worker pool terminated.")

        print("Local dispatcher exited cleanly.")


def pull(port: int):
    # clean message queue
    redis_client.delete("TaskQueue")

    # ZMQ context and socket setup
    context = zmq.Context()
    socket = context.socket(zmq.REP)
    socket.bind(f"tcp://*:{port}")

    print(f"[Pull] Pull mode running at port {port}")

    workers = []
    task_deadline = {}
    task_deadline_lock = threading.Lock()

    SHUTDOWN = False

    # deadline-based mechanism
    def deadline_monitor():
        while True:
            if SHUTDOWN:
                print("[Deadline] Monitor exiting...")
                return

            now = time.time()
            with task_deadline_lock:
                expired = [tid for tid, ddl in task_deadline.items()
                           if ddl != "NO LIMIT" and now > ddl]

                for tid in expired:
                    print(f"[Deadline] Task {tid} timed out.")
                    update_task_status(
                        tid,
                        None,
                        None,
                        "FAILED",
                        WorkerFailure
                    )
                    del task_deadline[tid]

            time.sleep(0.2)

    # start monitor thread
    monitor_thread = threading.Thread(target=deadline_monitor, daemon=True)
    monitor_thread.start()

    try:
        while True:
            try:
                frames = socket.recv_multipart()
            except zmq.error.ContextTerminated:
                print("[Pull] Context terminated, exiting main loop")
                break
            except Exception as e:
                print(f"[Pull] recv error: {e}")
                continue

            msg = deserialize(frames[-1].decode())

            # ========== register worker ==========
            if msg["type"] == "register_worker":
                try:
                    worker_id = msg.get("worker_id")
                    workers.append(worker_id)
                    print(f"Registered worker: {worker_id}")

                    ack = serialize({"ok": True})
                    socket.send_multipart([b"", ack.encode()])
                except Exception as e:
                    print(f"Error registering worker: {e}")
                    err_ack = serialize({"ok": False})
                    socket.send_multipart([b"", err_ack.encode()])
                continue

            # ========== worker requests a task ==========
            elif msg["type"] == "request_task":
                try:
                    task_id = redis_client.rpop("TaskQueue")
                    if not task_id:
                        resp = serialize({"task": None})
                        socket.send_multipart([b"", resp.encode()])
                        continue

                    # retrieve the task from Redis
                    task_id = task_id.decode()
                    task, err_msg = retrieve_task(task_id)
                    if task is None:
                        print(err_msg)
                        resp = serialize({"task": None})
                        socket.send_multipart([b"", resp.encode()])
                        continue

                    # update task status to RUNNING
                    success, err_msg = update_task_status(
                        task_id,
                        task["fn_payload"],
                        task["param_payload"],
                        "RUNNING",
                        None
                    )
                    if not success:
                        print(err_msg)
                        resp = serialize({"task": None})
                        socket.send_multipart([b"", resp.encode()])
                        continue

                    print(f"Dispatching task {task_id} to worker")

                    # send the task to the worker
                    resp = serialize({"task": serialize(task)})
                    socket.send_multipart([b"", resp.encode()])

                    # deadline-based mechanism
                    timeout = task.get("timeout", None)
                    if timeout and timeout > 0:
                        deadline = time.time() + timeout
                        with task_deadline_lock:
                            task_deadline[task_id] = deadline
                        print(f"Deadline set for task {task_id}: {timeout}s")
                    else:
                        task_deadline[task_id] = "NO LIMIT"

                except Exception as e:
                    print(f"Error dispatching task: {str(e)}")
                    resp = serialize({"task": None})
                    socket.send_multipart([b"", resp.encode()])
                    continue

            # ========== handle task result ==========
            elif msg["type"] == "task_result":
                try:
                    task_id = msg["task_id"]

                    success, err_msg = update_task_status(
                        task_id,
                        msg["fn_payload"],
                        msg["param_payload"],
                        msg["status"],
                        msg["result"]
                    )

                    with task_deadline_lock:
                        if task_id not in task_deadline:
                            ack = serialize({"ok": False})
                            socket.send_multipart([b"", ack.encode()])
                            continue
                        del task_deadline[task_id]

                    print(f"Received result for task {task_id}, result: {msg['result']}")

                    if not success:
                        print(err_msg)
                        ack = serialize({"ok": False})
                        socket.send_multipart([b"", ack.encode()])
                        continue

                    ack = serialize({"ok": True})
                    socket.send_multipart([b"", ack.encode()])

                except Exception as e:
                    print(f"Error in pull dispatcher: {str(e)}")
                    ack = serialize({"ok": False})
                    socket.send_multipart([b"", ack.encode()])
                    continue

    except KeyboardInterrupt:
        print("\n[Pull] KeyboardInterrupt detected, shutting down...")

    finally:
        # instruct monitor thread to exit
        SHUTDOWN = True

        # close socket & context
        try:
            print("[Pull] Closing ZMQ socket...")
            socket.close(linger=0)
        except:
            pass

        try:
            print("[Pull] Terminating ZMQ context...")
            context.term()
        except:
            pass

        print("[Pull] Pull mode exited cleanly.")


def push(port: int, num_workers: int):
    # Config
    time_out = 400   # ms
    time_check = 200 # ms

    pubsub = redis_client.pubsub()
    pubsub.subscribe("Tasks")

    context = zmq.Context()
    router = context.socket(zmq.ROUTER)
    router.bind(f"tcp://*:{port}")

    print(f"[Pull] Push mode running at port {port}")

    live_workers = {}
    available_workers = []
    busy_workers = {}
    tasks = []

    SHUTDOWN = False

    # THREAD 1: Worker router
    def push_worker_router():
        while not SHUTDOWN:
            try:
                if router.poll(50):  # 50ms
                    frames = router.recv_multipart()
                else:
                    continue
            except zmq.error.ContextTerminated:
                print("[Push] Router thread: context terminated.")
                break
            except Exception:
                if SHUTDOWN:
                    break
                continue

            try:
                worker_id = frames[0]
                payload   = frames[-1]

                msg = deserialize(payload.decode())
            except Exception as e:
                print(f"Error parsing message: {e}")
                continue

            # --- register ---
            if msg["type"] == "register_worker":
                try:
                    live_workers[worker_id] = time.time()
                    available_workers.append(worker_id)
                    print(f"Registered worker: {worker_id}")
                except Exception as e:
                    print(f"Error registering worker: {str(e)}")
                continue

            # --- task result ---
            elif msg["type"] == "task_result":
                try:
                    success, err_msg = update_task_status(
                        msg["task_id"],
                        msg["fn_payload"],
                        msg["param_payload"],
                        msg["status"],
                        msg["result"]
                    )

                    if worker_id in busy_workers:
                        del busy_workers[worker_id]

                    available_workers.append(worker_id)

                    print(f"Received result for task {msg['task_id']}, result: {msg['result']}")
                except Exception as e:
                    print(f"Error in push dispatcher: {str(e)}")
                continue

            # --- heartbeat ---
            elif msg["type"] == "heartbeat":
                try:
                    live_workers[worker_id] = time.time()
                except Exception as e:
                    print(f"Error receiving heartbeats: {e}")
                continue



    # THREAD 2: Redis task listener
    def receive_tasks():
        try:
            for message in pubsub.listen():
                if SHUTDOWN:
                    print("[Push] Task receiver exiting...")
                    return

                if message["type"] == "message":
                    try:
                        raw = message["data"]
                        if isinstance(raw, bytes):
                            task_id = raw.decode()
                        else:
                            task_id = raw
                        print(f"Received task ID: {task_id}")

                        task, err_msg = retrieve_task(task_id)
                        if task is None:
                            print(err_msg)
                            continue

                        tasks.append((task_id, task["fn_payload"], task["param_payload"]))

                    except Exception as e:
                        print(f"Error processing task: {str(e)}")
                        continue
        except Exception:
            print("[Push] Stop listen to redis pubsub.")
            return



    # THREAD 3: Heartbeat monitor
    def heartbeat_monitor():
        while not SHUTDOWN:
            current_time = time.time()

            dead_workers = [
                wid for wid, ts in live_workers.items()
                if current_time - ts > time_out/1000
            ]

            for wid in dead_workers:
                print(f"Removing dead worker: {wid}")
                live_workers.pop(wid, None)
                if wid in available_workers:
                    available_workers.remove(wid)
                if wid in busy_workers:
                    tid = busy_workers.pop(wid)
                    update_task_status(
                        tid,
                        None,
                        None,
                        "FAILED",
                        WorkerFailure
                    )

            time.sleep(time_check / 1000)

        print("[Push] Heartbeat monitor exiting...")



    # Launch threads
    t1 = threading.Thread(target=push_worker_router, daemon=True)
    t2 = threading.Thread(target=receive_tasks, daemon=True)
    t3 = threading.Thread(target=heartbeat_monitor, daemon=True)

    t1.start()
    t2.start()
    t3.start()


    # MAIN LOOP (dispatch)
    try:
        while True:
            if SHUTDOWN:
                break

            if not tasks or not available_workers:
                time.sleep(0.01)
                continue

            task_id, func_body, param_payload = tasks.pop(0)

            try:
                success, err_msg = update_task_status(
                    task_id, func_body, param_payload, "RUNNING", None
                )
                if not success:
                    print(err_msg)
                    continue

                worker_id = available_workers.pop(0)
                busy_workers[worker_id] = task_id

                task = {
                    "task_id": task_id,
                    "fn_payload": func_body,
                    "param_payload": param_payload
                }
                payload = serialize({
                    "type": "new_task",
                    "task": serialize(task)
                })
                router.send_multipart([worker_id, b"", payload.encode()])
                print(f"Dispatched task {task_id} → {worker_id}")

            except Exception as e:
                print(f"Error dispatching task: {str(e)}")
                continue

    except KeyboardInterrupt:
        print("\n[Push] KeyboardInterrupt detected; shutting down...")

    finally:
        # signal all threads to exit
        SHUTDOWN = True

        # close redis pubsub
        try:
            pubsub.close()
            print("[Push] Pubsub closed.")
        except:
            pass

        # close ZMQ socket
        try:
            router.close(linger=0)
            print("[Push] Router socket closed.")
        except:
            pass

        # close ZMQ context
        try:
            context.term()
            print("[Push] Context terminated.")
        except:
            pass

        print("[Push] Dispatcher exited cleanly.")

# -------------------- helper functions --------------------
def parse_args():
    parser = argparse.ArgumentParser(
        description="Task dispatcher service",
        usage=USAGE
    )

    parser.add_argument(
        "-m", "--mode",
        choices=["local", "pull", "push"],
        required=True,
        help="Mode of dispatcher: local, pull, or push"
    )

    parser.add_argument(
        "-p", "--port",
        type=int,
        required=True,
        help="Port number to run the service on"
    )

    parser.add_argument(
        "-w", "--workers",
        type=int,
        default=1,
        help="Number of worker processors"
    )

    return parser.parse_args()


# -------------------- main function --------------------
def main():
    args = parse_args()

    mode = args.mode
    port = args.port
    num_workers = args.workers

    print(f"Starting task dispatcher in {mode} mode on port {port} "
          f"with {num_workers} worker processors.")

    if mode == "local":
        local(num_workers)
    elif mode == "pull":
        pull(port)
    elif mode == "push":
        push(port, num_workers)
    else:
        print("Invalid mode. Please choose from: local, pull, push.")


if __name__ == "__main__":
    main()