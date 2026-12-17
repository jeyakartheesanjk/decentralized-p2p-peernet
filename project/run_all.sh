#!/bin/sh
# Reproduce every result in ../results (macOS or Linux, Python 3.11+; sim_dht.py also needs numpy).
# Everything binds to 127.0.0.1 only. Ports used: 7001-7003 (demos), 17100+ (V1 tests), 27100+ (V2 tests).
# Runtimes on an M1 Pro: demos ~1 min, experiments ~15 min per version, gossip diagnostic ~8 min.
set -e
cd "$(dirname "$0")"
R=../results
python3 -m py_compile jk-peernet/peernet.py jk-peernet-v2/peernet_v2.py
python3 harness/terminals.py "$R/run_demo" v1        # the script's three-terminal demo, real processes
python3 harness/terminals.py "$R/run_demo_v2" v2     # the same demo with V2
mkdir -p "$R/exp"
python3 harness/experiments.py "$R/exp" v1 > "$R/exp/summary_v1.log"   # echo, duplicates, tamper, outsider, scale
python3 harness/experiments.py "$R/exp" v2 > "$R/exp/summary_v2.log"
python3 harness/dfs_diag.py "$R/exp"                 # trace of one missed search (depth-first flood)
python3 harness/v2_gossip_diag.py "$R/exp" > "$R/exp/summary_v2_gossip.log"   # V2 misses: fan-out 4 vs all
python3 sim/sim_dht.py "$R/exp/sim_dht.json"         # simulation: flooding vs Kademlia, 50-5000 nodes
echo "done: $R"
