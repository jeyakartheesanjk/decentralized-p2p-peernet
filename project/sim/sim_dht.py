"""MINE (SIMULATION, no sockets): bounded flooding vs a Kademlia-style DHT lookup, as the network grows.

The script says flooding "can create unnecessary traffic as the network grows" and that a DHT routes "toward likely
providers". This counts it. Both models are idealised on purpose, to show the shape of the curves:

  Flooding  — the script's join rule (a new node bootstraps from a random earlier node and copies its peer list),
              FIND forwarded breadth-first with TTL=4, every node forwards a request once (perfect dedupe, i.e.
              better than V1's depth-first order). Messages = deliveries.
  Kademlia  — 64-bit random IDs, XOR distance, k=8 bucket size, alpha=3 parallel queries, routing tables filled
              from global knowledge (every bucket as full as the network allows). A lookup for a random key counts
              the RPCs until the k closest nodes are known; success = the true closest node was found.

Usage: python3 sim/sim_dht.py OUT.json
"""
import json
import random
import sys
from collections import deque

import numpy as np

K, ALPHA, BITS, TTL = 8, 3, 64, 4


def build_flood_net(n, rng):
    peers = [set() for _ in range(n)]
    for i in range(1, n):
        j = rng.randrange(i)
        peers[i] |= peers[j] | {j}          # HELLO reply: j's peers, then j itself
        peers[i].discard(i)
        peers[j].add(i)                      # j learns the newcomer
    return peers


def flood(peers, src, owner, ttl):
    """Breadth-first flood with a seen-set, using the script's TTL rule: the origin sends ttl=TTL; a node that
    receives ttl t answers if it has the content, else forwards with t-1 while t > 0. Each node forwards once."""
    seen = {src}
    msgs, found = 0, False
    q = deque([(src, None)])
    while q:
        u, t = q.popleft()
        if u == owner:
            found = True
            continue                          # the owner answers instead of forwarding
        if u == src:
            send = ttl
        elif t > 0:
            send = t - 1
        else:
            continue
        for v in peers[u]:
            msgs += 1
            if v not in seen:
                seen.add(v)
                q.append((v, send))
    return found, msgs, len(seen)


def build_kad(n, rng):
    ids = np.array([rng.getrandbits(BITS) for _ in range(n)], dtype=np.uint64)
    tables = []
    for i in range(n):
        x = ids ^ ids[i]
        b = np.zeros(n, dtype=np.int64)
        nz = x != 0
        b[nz] = np.floor(np.log2(x[nz].astype(np.float64))).astype(np.int64)
        b[~nz] = -1
        table = []
        for bucket in np.unique(b[b >= 0]):
            members = np.nonzero(b == bucket)[0]
            if len(members) > K:
                members = rng.sample(list(members), K)
            table.extend(int(m) for m in members)
        tables.append(table)
    return ids, tables


def kad_lookup(ids, tables, src, key):
    dist = lambda v: int(ids[v]) ^ key
    shortlist = sorted(set(tables[src]), key=dist)[:K]
    queried = {src}
    rpcs = 0
    while True:
        todo = [v for v in shortlist if v not in queried][:ALPHA]
        if not todo:
            break
        for v in todo:
            queried.add(v)
            rpcs += 1
            shortlist = sorted(set(shortlist) | set(tables[v]), key=dist)[:K]
    true_closest = min(range(len(ids)), key=dist)
    return true_closest in shortlist, rpcs


def main():
    out = {"params": {"k": K, "alpha": ALPHA, "id_bits": BITS, "flood_ttl": TTL}, "rows": []}
    for n in (50, 200, 1000, 5000):
        rng = random.Random(7)
        peers = build_flood_net(n, rng)
        trials = 40
        fl = [flood(peers, rng.randrange(n), rng.randrange(n), TTL) for _ in range(trials)]
        ids, tables = build_kad(n, rng)
        kd = [kad_lookup(ids, tables, rng.randrange(n), rng.getrandbits(BITS)) for _ in range(trials)]
        row = {"N": n, "trials": trials,
               "flood_success": sum(f[0] for f in fl), "flood_msgs_avg": round(sum(f[1] for f in fl) / trials, 1),
               "flood_nodes_reached_avg": round(sum(f[2] for f in fl) / trials, 1),
               "peer_table_median": int(np.median([len(p) for p in peers])),
               "kad_success": sum(k[0] for k in kd), "kad_rpcs_avg": round(sum(k[1] for k in kd) / trials, 1),
               "kad_table_median": int(np.median([len(t) for t in tables]))}
        out["rows"].append(row)
        print(json.dumps(row), flush=True)
    with open(sys.argv[1], "w") as f:
        json.dump(out, f, indent=2)


if __name__ == "__main__":
    main()
