#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p logs
git init
git add bench.py task*.py verify_gustafson.py run_all.sh README.md .gitignore
git commit -m "Implement Gustafson weak scaling benchmarks"
for script in task1_mc.py task2_membw.py task3_serial_dom.py task4_nbody_weak.py; do
    python3 "$script"
    task="${script:0:5}"
    git add "logs/$task.jsonl"
    git commit -m "Record genuine $task telemetry"
done
python3 verify_gustafson.py | tee RESULTS.txt
git add RESULTS.txt
git commit -m "Verify scaling results"
