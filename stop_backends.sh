#!/bin/bash
# Gracefully stops all four backends (SIGINT -> each writes its metrics CSV).
cd "$(dirname "$0")"
for i in 1 2 3 4; do
    if [ -f pids/backend$i.pid ]; then
        kill -INT "$(cat pids/backend$i.pid)" 2>/dev/null
        rm -f pids/backend$i.pid
    fi
done
sleep 1
echo "backends stopped"