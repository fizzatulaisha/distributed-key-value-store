
import os
import sys
import time
import csv
import uuid
import statistics
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

# Add project root to Python path
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from client.client import Client


# ==========================================================
# BENCHMARK CONFIGURATION
# ==========================================================

WRITE_REQUESTS = 100
READ_REQUESTS = 100

CONCURRENT_CLIENTS = 10
REQUESTS_PER_CLIENT = 20

FAILURE_REQUESTS = 30

# Store benchmark results in the reports folder
REPORT_DIR = os.path.join(PROJECT_ROOT, "reports")
os.makedirs(REPORT_DIR, exist_ok=True)

CSV_FILE = os.path.join(REPORT_DIR, "benchmark_results.csv")

# Store individual request results
RESULTS = []


# ==========================================================
# COMMON FUNCTION: SEND AND MEASURE ONE REQUEST
# ==========================================================

def measure_request(operation, key, value=None, benchmark_name=""):

    client = Client()

    start_time = time.perf_counter()

    try:
        response = client.send_request(operation, key, value)

    except Exception as error:
        response = {
            "status": "error",
            "message": str(error)
        }

    end_time = time.perf_counter()

    # Calculate response time in milliseconds
    response_time = (end_time - start_time) * 1000

    # Read status returned by the coordinator
    if isinstance(response, dict):
        status = str(response.get("status", "unknown")).lower()
        message = str(response.get("message", ""))
    else:
        status = "invalid_response"
        message = "Server returned an invalid response"

    result = {
        "benchmark": benchmark_name,
        "operation": operation,
        "key": key,
        "response_time_ms": round(response_time, 3),
        "status": status,
        "message": message
    }

    RESULTS.append(result)

    return result


# ==========================================================
# COMMON FUNCTION: DISPLAY BENCHMARK SUMMARY
# ==========================================================

def display_summary(name, results):

    if not results:
        print(f"\n{name}: No results available.")
        return

    times = [item["response_time_ms"] for item in results]

    total_time = sum(times)

    average = statistics.mean(times)
    minimum = min(times)
    maximum = max(times)
    median = statistics.median(times)

    successful = sum(
        1 for item in results
        if item["status"] == "success"
    )

    partial = sum(
        1 for item in results
        if "partial" in item["status"]
    )

    failed = len(results) - successful - partial

    throughput = (
        len(results) / (total_time / 1000)
        if total_time > 0 else 0
    )

    print("\n" + "=" * 50)
    print(name)
    print("=" * 50)

    print("Total Requests:", len(results))
    print("Successful Requests:", successful)
    print("Partial Responses:", partial)
    print("Other Responses:", failed)

    print(f"Average Response Time: {average:.3f} ms")
    print(f"Minimum Response Time: {minimum:.3f} ms")
    print(f"Maximum Response Time: {maximum:.3f} ms")
    print(f"Median Response Time: {median:.3f} ms")
    print(f"Throughput: {throughput:.2f} requests/second")

    print("\nResponse Status Breakdown:")
    for status, count in Counter(
        item["status"] for item in results
    ).items():
        print(f"{status}: {count}")


# ==========================================================
# 1. WRITE BENCHMARK
# Measures SET operation performance
# ==========================================================

def benchmark_write():

    print("\nRunning WRITE benchmark...")

    results = []

    for number in range(WRITE_REQUESTS):

        key = f"benchmark_write_{uuid.uuid4().hex}"

        result = measure_request(
            "SET",
            key,
            f"value_{number}",
            "Write"
        )

        results.append(result)

    display_summary("WRITE BENCHMARK", results)


# ==========================================================
# 2. READ BENCHMARK
# Measures GET operation performance
# First stores keys, then retrieves them
# ==========================================================

def benchmark_read():

    print("\nPreparing data for READ benchmark...")

    keys = []

    # Create keys before measuring GET performance
    for number in range(READ_REQUESTS):

        key = f"benchmark_read_{uuid.uuid4().hex}"

        response = Client().send_request(
            "SET",
            key,
            f"value_{number}"
        )

        if isinstance(response, dict) and response.get("status") == "success":
            keys.append(key)

    print(f"Prepared {len(keys)} readable keys.")

    results = []

    for key in keys:

        result = measure_request(
            "GET",
            key,
            benchmark_name="Read"
        )

        results.append(result)

    display_summary("READ BENCHMARK", results)


# ==========================================================
# 3. CONCURRENCY BENCHMARK
# Measures performance with multiple simultaneous clients
# Each worker creates its own Client connection
# ==========================================================

def concurrent_worker(client_number):

    results = []

    for request_number in range(REQUESTS_PER_CLIENT):

        key = (
            f"concurrent_{client_number}_"
            f"{uuid.uuid4().hex}"
        )

        result = measure_request(
            "SET",
            key,
            f"value_{request_number}",
            "Concurrency"
        )

        results.append(result)

    return results


def benchmark_concurrency():

    print("\nRunning CONCURRENCY benchmark...")

    results = []

    start_time = time.perf_counter()

    with ThreadPoolExecutor(
        max_workers=CONCURRENT_CLIENTS
    ) as executor:

        futures = [
            executor.submit(concurrent_worker, number)
            for number in range(CONCURRENT_CLIENTS)
        ]

        for future in as_completed(futures):
            results.extend(future.result())

    total_time = time.perf_counter() - start_time

    display_summary("CONCURRENCY BENCHMARK", results)

    print(
        f"Total concurrent test duration: "
        f"{total_time:.3f} seconds"
    )


# ==========================================================
# 4. FAILURE BENCHMARK
# Measures requests while one storage node is unavailable
#
# IMPORTANT:
# Manually stop ONE storage node before continuing.
# This script does not stop or restart storage nodes.
# ==========================================================

def benchmark_failure():

    print("\n" + "=" * 50)
    print("FAILURE BENCHMARK")
    print("=" * 50)

    print("Make sure ONE storage node is stopped.")
    print("Keep the coordinator and remaining nodes running.")

    choice = input(
        "\nIs one storage node stopped? (yes/no): "
    ).strip().lower()

    if choice not in ("yes", "y"):

        print("Failure benchmark skipped.")
        return

    print("\nSending requests during node failure...")

    results = []

    for number in range(FAILURE_REQUESTS):

        key = f"benchmark_failure_{uuid.uuid4().hex}"

        result = measure_request(
            "SET",
            key,
            f"failure_value_{number}",
            "Failure"
        )

        results.append(result)

    display_summary("FAILURE BENCHMARK", results)


# ==========================================================
# SAVE ALL RESULTS TO CSV
# ==========================================================

def save_results():

    if not RESULTS:
        print("\nNo benchmark results to save.")
        return

    fieldnames = [
        "benchmark",
        "operation",
        "key",
        "response_time_ms",
        "status",
        "message"
    ]

    with open(
        CSV_FILE,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(RESULTS)

    print("\nBenchmark results saved successfully!")
    print("File location:", CSV_FILE)


# ==========================================================
# MAIN FUNCTION
# Runs all four benchmarks
# ==========================================================

def main():

    print("\nDISTRIBUTED KEY-VALUE STORE")
    print("PERFORMANCE BENCHMARKING")
    print("=" * 50)

    print("Make sure the coordinator and all storage")
    print("nodes are running before starting.")

    input("\nPress Enter to start benchmarking...")

    benchmark_write()

    benchmark_read()

    benchmark_concurrency()

    benchmark_failure()

    save_results()

    print("\nAll benchmark tasks completed.")


if __name__ == "__main__":
    main()
