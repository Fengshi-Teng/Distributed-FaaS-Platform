"""
DOCSTRING_PLACEHOLDER
"""

import uuid
import base64
import redis
import logging
import zmq
from util.helpers import serialize, deserialize
from util.data_models import RegisterFn, RegisterFnRep, ExecuteFnReq, ExecuteFnRep, TaskStatusRep, TaskResultRep
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse
from fastapi.responses import JSONResponse


app = FastAPI()
redis_client = redis.Redis(host="127.0.0.1", port=6379, db=0, decode_responses=True)
USAGE = """
Start the MPCSFaaS service
> uvicorn main:app --reload
"""
logger = logging.getLogger("mpcsfaas")
logging.basicConfig(level=logging.INFO)


@app.get("/", response_class=PlainTextResponse)
async def read_root():
    return USAGE


@app.post("/register_function")
async def register_function(body: RegisterFn) -> RegisterFnRep:
    logger.info(f"Received register_function request: {body}")
    # get function name and payload from the request
    name = body.name
    payload = body.payload

    # check if seriallized
    try:
        decoded = base64.b64decode(payload)
    except Exception:
        return JSONResponse(
            status_code=400,
            content={"error": "Payload must be a serialized function (pickle+base64)."}
        )

    if not name or not payload:
        return JSONResponse(
            status_code=400,
            content={"error": "Failed to store function in Redis", "details": str(exc)}
        )
    
    # create a unique function UUID
    func_id = str(uuid.uuid4())

    # serialize the function body
    func = {
        "type": "function",
        "name": name,
        "function_body": payload
    }

    # store the function in Redis including some basic metadata
    try:
        redis_client.set(func_id, serialize(func))
    except redis.RedisError as exc:
        return JSONResponse(
                status_code=500,
                content={"error": "Failed to store function in Redis", "details": str(exc)}
            )

    return RegisterFnRep(function_id=func_id)


@app.post("/execute_function")
async def execute_function(body: ExecuteFnReq) -> ExecuteFnRep:
    logger.info(f"Received execute_function request: {body}")
    # deserialize and execute the function
    func_id = str(body.function_id)
    payload = body.payload
    timeout = body.timeout
    if not func_id:
        return JSONResponse(
            status_code=400,
            content={"error": "Missing 'function_id' in request"}
        )
    
    # retrieve the function from Redis
    try:
        serialized_function = redis_client.get(func_id)
    except redis.RedisError as exc:
        return JSONResponse(
            status_code=500,
            content={"error": "Failed to read function from Redis", "details": str(exc)}
        )
    if serialized_function is None:
        return JSONResponse(
            status_code=404,
            content={"error": f"Function '{func_id}' not found"}
        )

    func = deserialize(serialized_function)
    if func.get("type", "") != "function":
        return JSONResponse(
            status_code=500,
            content={"error": f"Record '{func_id}' is not a valid function"}
        )
    
    func_body = func.get("function_body", None)
    if func_body is None:
        return JSONResponse(
            status_code=500,
            content={"error": f"Function body for '{func_id}' is invalid"}
        )
    logging.info(f"Function body retrieved for function_id {func_id}")
    logging.info(f"Function body: {func_body}")

    # compose a task by creating a unique task UUID and storing the payload in 
    # Redis (task id, fn payload, param payload)
    task_id = str(uuid.uuid4())
    task = {
        "type": "task",
        "task_id": task_id,
        "fn_payload": func_body,
        "param_payload": payload,
        "status": "QUEUED",
        "result": None
    }
    # for pull mode, configurable deadline-based mechanism
    if timeout:
        task["timeout"] = timeout
    try:
        redis_client.set(task_id, serialize(task))
    except redis.RedisError as exc:
        return 500, {"error": "Failed to store task in Redis", "details": str(exc)}
    logging.info(f"Task {task_id} stored in Redis")
    logging.info(f"Task details: {task}")


    # publish the task (i.e., using a “Tasks” channel) with
    try:
        redis_client.publish("Tasks", task_id)
        redis_client.lpush("TaskQueue", task_id)
    except Exception as exc:
        return JSONResponse(
            status_code=500,
            content={"error": "Failed to publish task", "details": str(exc)}
        )
    # ZMQ.publish("Tasks", task_id)
    # res = None

    return ExecuteFnRep(task_id=task_id)


@app.get("/status/{task_id}")
async def status(task_id: str) -> TaskStatusRep:
    # retrieve the status from Redis for a given task UUID
    if not task_id:
        return JSONResponse(
            status_code=400,
            content={"error": "Missing 'task_id' in request"}
        )
    # retrieve the task status from Redis
    task_status = redis_client.get(task_id)
    if task_status is None:
        return JSONResponse(
            status_code=404,
            content={"error": f"Task '{task_id}' not found"}
        )
    status = deserialize(task_status).get("status", "UNKNOWN")
    
    return TaskStatusRep(task_id=task_id, status=status)


@app.get("/result/{task_id}")
async def result(task_id: str):
    # retrieve the result from Redis for a given task UUID
    if not task_id:
        return JSONResponse(
            status_code=400,
            content={"error": "Missing 'task_id' in request"}
        )
    # retrieve the task result from Redis
    task_status = redis_client.get(task_id)
    if task_status is None:
        return JSONResponse(
            status_code=404,
            content={"error": f"Task '{task_id}' not found"}
        )
    status = deserialize(task_status).get("status", "UNKNOWN")
    result = deserialize(task_status).get("result", None)

    print(status, result)
    if result is None:
        result = "NONE"
    return TaskResultRep(task_id=task_id, status=status, result=result)

