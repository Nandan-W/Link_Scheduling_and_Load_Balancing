#!/bin/bash
# Usage: ./start_backends.sh [sched] [quantum]
#   ./start_backends.sh fcfs
#   ./start_backends.sh rr 4096
# Env:   SLOW_BACKEND=4  -> backend #4 runs with server_threads=1 
cd "$(dirname "$0")"
SCHED=${1:-fcfs}
Q=${2:-0}

mkdir -p data results pids cfg

# Generate the per-backend configs and the client->LB config from config.json
python3 - <<'PY'
import json, os
c = json.load(open('config.json'))
lb = c['load_balancer']
slow = int(os.environ.get('SLOW_BACKEND', '0'))

# B2: copy of config.json whose server.ip/port point at the load balancer
cc = json.loads(json.dumps(c))
cc['server']['ip'], cc['server']['port'] = lb['ip'], lb['port']
json.dump(cc, open('cfg/config_client_lb.json', 'w'), indent=2)

# B3: one config per backend
for i, be in enumerate(lb['backends'], 1):
    b = json.loads(json.dumps(c))
    b['server']['ip'], b['server']['port'] = be['ip'], be['port']
    if i == slow:
        b['server']['server_threads'] = 1
    json.dump(b, open('cfg/cfg_b%d.json' % i, 'w'), indent=2)
PY

QARG=""
[ "$Q" != "0" ] && QARG="--quantum $Q"

for i in 1 2 3 4; do
    ./server --sched "$SCHED" $QARG --file ./data \
        --config cfg/cfg_b$i.json --metrics-out results/backend$i.csv \
        > results/backend$i.log 2>&1 &
    echo $! > pids/backend$i.pid
done

sleep 1
for i in 1 2 3 4; do
    if kill -0 "$(cat pids/backend$i.pid)" 2>/dev/null; then
        echo "backend $i up (pid $(cat pids/backend$i.pid))"
    else
        echo "backend $i FAILED - see results/backend$i.log"
    fi
done
echo "sched=$SCHED quantum=$Q slow_backend=${SLOW_BACKEND:-none}"