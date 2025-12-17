# Project Testing Guide

This project contains **three test files**, executed **in the following
order**:

1.  `tests/test_excution.py`
This file fully verifies the system’s end-to-end task workflow:
    Function registration
    Scheduling tasks
    Redis task queue handling
    Worker processing
    Status transitions: QUEUED → RUNNING → COMPLETE
    Returning results, including primitive and object types
    Serialization/deserialization integrity
2.  `tests/test_fault_tolerance.py`
This test ensures the system can:
    Detect function execution failure
    Surface the correct error message
    Handle worker timeout (worker dies / never responds)
    Mark task as "FAILED"
    Store WorkerFailure exception in result
3.  `tests/test_webservice.py`
This test ensures the HTTP API strictly follows requirements:
    Function registration must validate input
    Execute_function must accept serialized payload
    Status endpoint works
    Result endpoint works
    Roundtrip return values correct
    Consistent response formats
    Must not crash on bad input

------------------------------------------------------------------------

## How to Run the Tests

### (1) Install the project

    cd project-just-try-it
    pip install .

### (2) Start Redis

    redis-server

### (3) Start the web server

    cd mpcsfaas
    uvicorn main:app --reload

### (4) Launch task dispatcher

#### Pull mode:

    python task_dispatcher.py -m pull -p 5678 -w 4

#### Push mode:

    python task_dispatcher.py -m push -p 5678 -w 4

### (5) Start EXACTLY 4 workers

#### Pull workers:

    python pull_worker.py 4 tcp://localhost:5678

#### Push workers:

    python push_worker.py 4 tcp://localhost:5678

### (6) Special handling for test_fault_tolerance.py

When pytest prints:

    tests/test_fault_tolerance.py .

immediately press CTRL+C on the worker terminal** to simulate worker
crash.

### (7) After finishing pull mode, repeat steps (4)-(6) for push mode.

### (8) If tests fail

Run them a few more times --- concurrency tests may intermittently fail.

------------------------------------------------------------------------

## Expected Output if All Tests Pass

    ============================== test session starts =============================
    platform darwin -- Python 3.12.7, pytest-7.4.4, pluggy-1.0.0
    rootdir: XXX/project-just-try-it
    plugins: anyio-4.2.0 
    collected 11 items                  

    tests/test_excution.py .....                                       [ 45%]
    tests/test_fault_tolerance.py ..                                   [ 63%]
    tests/test_webservice.py ....                                      [100%]

    ============================== 11 passed in 42.56s =============================
