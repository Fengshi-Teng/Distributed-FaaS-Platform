import uuid
from pydantic import BaseModel

# function registration
class RegisterFn(BaseModel):
    name: str
    payload: str

class RegisterFnRep(BaseModel):
    function_id: uuid.UUID

# function execution
class ExecuteFnReq(BaseModel):
    function_id: uuid.UUID
    payload: str
    timeout: int | None = None # optional timeout in seconds

class ExecuteFnRep(BaseModel):
    task_id: uuid.UUID

# task status and result reporting
class TaskStatusRep(BaseModel):
    task_id: uuid.UUID
    status: str

class TaskResultRep(BaseModel):
    task_id: uuid.UUID
    status: str
    result: str