import csv
import sys
import math
from collections import defaultdict

def percentile(values, p):
    values = sorted(values)
    k = math.ceil(p / 100 * len(values)) - 1
    return values[max(0, k)]

def analyze(path):
    with open(path) as f:
        rows = list(csv.DictReader(f))

    waiting = [
        int(r["start_ns"]) - int(r["arrival_ns"])
        for r in rows
    ]

    response = [
        int(r["finish_ns"]) - int(r["arrival_ns"])
        for r in rows
    ]

    span = (
        max(int(r["finish_ns"]) for r in rows)
        - min(int(r["arrival_ns"]) for r in rows)
    )

    throughput = len(rows) / (span / 1e9)

    print(f"\n===== {path} =====")
    print(f"requests = {len(rows)}")
    print(f"waiting_p50_ms = {percentile(waiting, 50) / 1e6:.6f}")
    print(f"waiting_p99_ms = {percentile(waiting, 99) / 1e6:.6f}")
    print(f"throughput_req_s = {throughput:.6f}")

    classes = defaultdict(list)

    for r, resp in zip(rows, response):
        b = int(r["bytes"])

        if b < 5000:
            cls = "small"
        elif b < 50000:
            cls = "medium"
        else:
            cls = "large"

        classes[cls].append(resp / max(1, b))

    for cls in ["small", "medium", "large"]:
        vals = classes[cls]
        print(
            f"{cls}_slowdown_p50_ns_byte = "
            f"{percentile(vals, 50):.6f}"
        )
        print(
            f"{cls}_slowdown_p99_ns_byte = "
            f"{percentile(vals, 99):.6f}"
        )

    # RR/DRR information
    forfeited = sum(int(r["forfeited_bytes"]) for r in rows)
    print(f"total_forfeited_bytes = {forfeited}")

    # Per filename, useful for RR vs DRR analysis
    for filename in sorted(set(r["filename"] for r in rows)):
        sub = [r for r in rows if r["filename"] == filename]
        print(
            f"file {filename}: requests={len(sub)}, "
            f"forfeited={sum(int(r['forfeited_bytes']) for r in sub)}"
        )

if __name__ == "__main__":
    for path in sys.argv[1:]:
        analyze(path)