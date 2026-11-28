# Testing and Benchmarking Report

## 1. Introduction

This report presents the protocol unit testing and performance benchmarking work performed for the Distributed Key-Value Store project.

## 2. Testing

**Test File:** `tests/test_protocol.py`

The shared communication protocol was tested using Python's built-in `unittest` framework.

### Test Coverage

- Valid SET, GET, and DELETE requests
- Invalid operations
- Missing or empty request IDs
- Missing, empty, and non-string keys
- SET requests without values
- Non-dictionary requests
- JSON message sending and receiving
- Invalid JSON messages
- Incomplete messages
- Closed connections
- Messages exceeding the 1 MB size limit

### Test Results

| Metric | Result |
|---|---:|
| Total test cases | 17 |
| Passed | 17 |
| Failed | 0 |

All 17 protocol unit tests passed successfully.

## 3. Performance Benchmarking

**Benchmark File:** `tests/benchmark.py`

A benchmarking script was added to evaluate the performance of the Distributed Key-Value Store.

The script records benchmark execution results for analysis.

## 4. Benchmark Results

**Results File:** `reports/benchmark_results.csv`

The CSV file contains the recorded benchmark data, including:

- Benchmark name
- Operation type
- Key
- Response time (milliseconds)
- Operation status
- Response message

The CSV file can be used for further performance analysis and visualization.

## 5. Project Contributions

The following files were added:

1. `tests/test_protocol.py`
2. `tests/benchmark.py`
3. `reports/benchmark_results.csv`
4. `reports/testing_report.md`

## 6. Conclusion

Protocol unit testing was completed successfully, with all test cases passing. A benchmarking script and CSV results file were also added to support performance evaluation of the distributed key-value store.