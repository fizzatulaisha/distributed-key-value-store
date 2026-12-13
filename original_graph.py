"""Recreates the original 'Benchmark Performance Comparison' bar graph.

    python original_graph.py                      # uses the original values (read off your graph)
    python original_graph.py results.json         # or plot values from a benchmark results.json

Needs: pip install matplotlib
"""
import json
import sys

import matplotlib.pyplot as plt

# Average response time (ms), read off the original benchmark_graph.png (approximate)
data = {"Concurrency": 12.27, "Failure": 0.78, "Read": 0.44, "Write": 1.02}

if len(sys.argv) > 1:  # optional: use results.json written by benchmarks/benchmark.py
    r = json.load(open(sys.argv[1]))
    data = {k.capitalize(): r[k]["avg_ms"] for k in ("concurrency", "failure", "read", "write")}

plt.figure(figsize=(9, 5))
plt.bar(list(data.keys()), list(data.values()), width=0.5)
plt.title("Benchmark Performance Comparison")
plt.xlabel("Benchmark")
plt.ylabel("Average Response Time (ms)")
plt.tight_layout()
plt.savefig("benchmark_graph.png", dpi=300)
print("saved benchmark_graph.png")
