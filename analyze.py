import csv, sys, math
from collections import defaultdict

def load(path):
    rows = []
    with open(path) as f:
        for r in csv.DictReader(f):
            for k in ['bytes','rounds','forfeited_bytes','arrival_ns','start_ns','finish_ns']:
                r[k] = int(r[k])
            rows.append(r)
    return rows

def percentile(sorted_vals, p):
    idx = math.ceil(p/100 * len(sorted_vals)) - 1   #  nearest-rank
    return sorted_vals[max(0, idx)]

def analyze(path):
    rows = load(path)
    waiting = sorted(r['start_ns'] - r['arrival_ns'] for r in rows)
    response = sorted(r['finish_ns'] - r['arrival_ns'] for r in rows)
    n = len(rows)
    span = max(r['finish_ns'] for r in rows) - min(r['arrival_ns'] for r in rows)
    throughput = n / (span / 1e9)  # requests/sec

    print(f"--- {path} ---")
    print(f"N={n}  waiting p50={waiting[len(waiting)//2]}ns  p99={percentile(waiting,99)}ns")
    print(f"throughput={throughput:.2f} req/s")

    #  slowdown by size class
    classes = defaultdict(list)
    for r in rows:
        b = r['bytes']
        cls = 'small' if b < 5000 else 'medium' if b < 50000 else 'large'
        resp = r['finish_ns'] - r['arrival_ns']
        classes[cls].append(resp / max(1,b))  # ns/byte

    for cls, vals in classes.items():
        vals.sort()
        print(f"  {cls}: slowdown p50={vals[len(vals)//2]:.2f} ns/byte  p99={percentile(vals,99):.2f} ns/byte")
    print()

if __name__ == "__main__":
    for path in sys.argv[1:]:
        analyze(path)