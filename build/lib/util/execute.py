import uuid
import redis
from util.helpers import serialize, deserialize


redis_client = redis.Redis(host="127.0.0.1", port=6379, db=0, decode_responses=True)


class WorkerFailure(Exception):
    pass


def register(socket):
    """
    Register this worker with the dispatcher at startup.
    The REQ/REP pattern requires: send -> recv.
    """
    worker_id = str(uuid.uuid4())
    reg_payload = serialize({
        "type": "register_worker",
        "worker_id": worker_id
    })
    socket.send_multipart([b"", reg_payload.encode()])
    _ = socket.recv_multipart()
    return worker_id


def retrieve_task(task_id: uuid.UUID):
    # retrieve the task from Redis
    try:
        serialized_task = redis_client.get(str(task_id))
        if serialized_task is None:
            return None, "Task not found"
        task = deserialize(serialized_task)
        return task, "Task retrieved successfully"
    except redis.RedisError as exc:
        return None, f"Failed to retrieve task from Redis: {str(exc)}"


def execute_fn(task_id: uuid.UUID, ser_fn: str, ser_params: str):
    # deserilaize function and params
    try:
        fn = deserialize(ser_fn)
        params = deserialize(ser_params)
        if params is None or len(params) != 2:
            return task_id, "FAILED", "Invalid parameters"
        args = params[0]
        if not isinstance(args, tuple):
            return task_id, "FAILED", "Invalid parameters: args should be a tuple"
        kwargs = params[1]
        if not isinstance(kwargs, dict):
            return task_id, "FAILED", "Invalid parameters: kwargs should be a dict"
    except Exception as e:
        return task_id, "FAILED", f"Deserialization failed: {str(e)}"

    try:
        # execute the function
        result = fn(*args, **kwargs)
        # serialize and return the results
        return task_id, "COMPLETE", result
    except Exception as e:
        result = f"Function execution failed: {str(e)}"
        return task_id, "FAILED", result


def update_task_status(task_id: uuid.UUID,
                       func_body: str,
                       arguments: str,
                       status: str,
                       result: str):
    # create task object
    task = {
        "type": "task",
        "task_id": task_id,
        "fn_payload": func_body,
        "param_payload": arguments,
        "status": status,
        "result": serialize(result)
    }
    # store the task in Redis
    try:
        redis_client.set(str(task_id), serialize(task))
        return True, "Task status updated successfully"
    except redis.RedisError as exc:
        return False, f"Failed to update task status in Redis: {str(exc)}"


def execute_and_update(task_id: uuid.UUID, func_body: str, arguments: str):
    # execute the function
    task_id, status, result = execute_fn(task_id, func_body, arguments)

    # update the task status in Redis
    success, msg = update_task_status(task_id, func_body,
                                      arguments, status, result)
    if not success:
        print(msg)

