# Testing and Benchmarking Report

## 1. Introduction

This report presents the testing and performance benchmarking work performed for the Distributed Key-Value Store project.

The testing activities include protocol unit testing, storage unit testing, and performance benchmarking under different storage-node availability conditions.

## 2. Unit Testing

The project uses Python's built-in `unittest` framework to verify the correctness of its communication protocol and storage operations.

### 2.1 Protocol Unit Testing

**Test File:** `tests/test_protocol.py`

A total of 17 test cases were implemented to verify the shared communication protocol.

**Test Coverage:**

- Valid SET, GET, and DELETE requests
- Invalid operations
- Missing or empty request IDs
- Missing, empty, and non-string keys
- SET requests without values
- Non-dictionary requests
- JSON message sending and receiving
- Invalid JSON messages
- JSON messages that are not dictionary objects
- Incomplete messages
- Closed connections without data
- Messages exceeding the maximum 1 MB size limit

### 2.2 Storage Unit Testing

**Test File:** `tests/test_storage.py`

A total of 4 test cases were implemented to verify the functionality of the key-value storage component.

**Test Coverage:**

- Setting key-value pairs successfully
- Retrieving stored values
- Deleting existing keys
- Deleting missing keys and verifying tombstone handling

### 2.3 Unit Testing Summary

| Metric | Protocol Testing | Storage Testing | Total |
|---|---:|---:|---:|
| Test Cases | 17 | 4 | 21 |

The project includes 21 unit test cases covering protocol validation, message communication, message size limits, and storage operations.

## 3. Performance Benchmarking

**Benchmark File:** `tests/benchmark.py`

A benchmarking script was developed to evaluate the performance and behavior of the Distributed Key-Value Store.

The script measures:

- Write performance using SET requests
- Read performance using GET requests
- Concurrent request handling
- Failure handling when storage nodes are unavailable

The benchmark records response time, operation status, response messages, successful nodes, and failed nodes where available.

### 3.1 Benchmark Configuration

| Parameter | Value |
|---|---|
| Write Requests | 100 |
| Read Requests | Up to 100 |
| Concurrent Requests | 200 |
| Concurrent Workers | 10 |
| Failure Test Requests | 30 |
| Coordinator Port | 8000 |
| Storage Node Ports | 8001, 8002, 8003 |
| Socket Timeout | 3 seconds |

## 4. Benchmark Results

**Results File:** `reports/benchmark_results.csv`

The benchmarking script was executed under three different storage-node availability scenarios.

### 4.1 Scenario 1: All Storage Nodes Running

All three storage nodes (Node1, Node2, and Node3) were active during this test.

#### Request Results

| Benchmark | Total Requests | Successful | Partial Failure | Errors |
|---|---:|---:|---:|---:|
| Write | 100 | 97 | 1 | 2 |
| Read | 97 | 97 | 0 | 0 |
| Concurrency | 200 | 192 | 5 | 3 |

#### Average Response Time

| Benchmark | Average Response Time |
|---|---:|
| Write | 97.768 ms |
| Read | 44.650 ms |
| Concurrency | 895.117 ms |

**Observation:**

All prepared read requests completed successfully. Some write and concurrent requests returned partial-failure or error responses even though all storage nodes were running.

### 4.2 Scenario 2: One Storage Node Offline

Node3 (port 8003) was stopped while Node1 and Node2 remained active.

#### Request Results

| Benchmark | Total Requests | Successful | Partial Failure | Errors |
|---|---:|---:|---:|---:|
| Write | 100 | 96 | 4 | 0 |
| Read | 96 | 96 | 0 | 0 |
| Concurrency | 200 | 185 | 4 | 11 |
| Failure | 30 | 0 | 10 | 20 |

#### Average Response Time

| Benchmark | Average Response Time |
|---|---:|
| Write | 96.533 ms |
| Read | 43.109 ms |
| Concurrency | 807.214 ms |
| Failure | 2625.387 ms |

**Observation:**

The failure benchmark identified Node3 as unavailable in the sample responses, while Node1 and Node2 were reported as successful. The test also recorded partial-failure and error responses.

### 4.3 Scenario 3: Two Storage Nodes Offline

Node2 (port 8002) and Node3 (port 8003) were stopped while Node1 remained active.

#### Request Results

| Benchmark | Total Requests | Successful | Partial Failure | Errors |
|---|---:|---:|---:|---:|
| Write | 100 | 98 | 0 | 2 |
| Read | 99 | 99 | 0 | 0 |
| Concurrency | 200 | 150 | 10 | 40 |
| Failure | 30 | 0 | 2 | 28 |

#### Average Response Time

| Benchmark | Average Response Time |
|---|---:|
| Write | 88.004 ms |
| Read | 35.316 ms |
| Concurrency | 1560.285 ms |
| Failure | 2951.352 ms |

**Observation:**

The sample failure responses identified Node2 and Node3 as unavailable, while Node1 remained reachable. Concurrent request errors and response times increased under this reduced-node scenario.

## 5. Overall Observations

- All prepared read requests completed successfully in the recorded benchmark runs.
- Write operations experienced occasional partial failures and errors, including when all storage nodes were running.
- Concurrent requests showed increased response times and some errors under load.
- When one or two storage nodes were stopped, the failure benchmark recorded partial-failure and error responses.
- Sample responses included successful-node and failed-node information, helping identify unavailable storage nodes.
- Not every error response contained explicit failed-node information, so failure detection counts were based on the information returned by the coordinator.

The results represent the observed system behavior during the recorded benchmark runs.

## 6. Project Contributions

The following testing and benchmarking files were added or maintained:

1. `tests/test_protocol.py`
2. `tests/test_storage.py`
3. `tests/benchmark.py`
4. `reports/benchmark_results.csv`
5. `reports/testing.md`

## 7. Conclusion

Protocol and storage unit testing include a total of 21 test cases: 17 protocol tests and 4 storage tests.

Performance benchmarking was conducted under three different storage-node availability scenarios: all nodes running, one node offline, and two nodes offline.

The tests provide information about protocol validation, storage functionality, write and read performance, concurrent request handling, and system behavior during node failures.

The benchmarking script and CSV results provide measurable data for evaluating the performance and reliability of the Distributed Key-Value Store.