"""MINE: why does FIND miss a file 3 hops away? Log every FIND arrival (who, ttl, first or duplicate) on the
script's unchanged PeerNode by wrapping PeerNode.handle. Usage: python3 harness/dfs_diag.py RESULTS_DIR"""
import json, sys, threading, time, random
from pathlib import Path
sys.argv = [sys.argv[0], sys.argv[1], "v1"]
import experiments as ex                                    # same loader, counter and Net as the experiments

LOG, L = [], threading.Lock()
orig = ex.pn.PeerNode.handle


def logged(self, message):
    if message.get("type") == "FIND":
        with self.seen_lock:
            first = message.get("request_id") not in self.seen_requests
        with L:
            LOG.append({"t": time.time(), "node": self.port, "ttl": message.get("ttl"), "first": first,
                        "from": message.get("sender", {}).get("port")})
    return orig(self, message)


ex.pn.PeerNode.handle = logged
out = {}
for attempt in range(40):                                    # find one failed ask with the owner <= 3 hops away
    rng = random.Random(1000 + attempt)
    net = ex.Net("diag")
    try:
        for i in range(50):
            net.add(rng.choice(net.nodes) if net.nodes else None)
        owner = rng.choice(net.nodes); asker = rng.choice([n for n in net.nodes if n is not owner])
        h = ex.hops(net, asker, owner)
        if h is None or h > 3:
            continue
        cid = owner.store_bytes(b"needle\n")
        LOG.clear()
        net.run(asker.request_content, cid, settle=2.0)
        found = (asker.storage / cid).exists()
        if found:
            continue
        # the shortest path, and what each node on it saw first
        by = {n.port: n for n in net.nodes}
        prev, frontier, seen = {}, [asker.port], {asker.port}
        while frontier and owner.port not in seen:
            nxt = []
            for p in frontier:
                for _, q in by[p].peer_list_as_tuples():
                    if q in by and q not in seen:
                        seen.add(q); prev[q] = p; nxt.append(q)
            frontier = nxt
        path = [owner.port]
        while path[-1] != asker.port:
            path.append(prev[path[-1]])
        path = path[::-1]
        t0 = min(e["t"] for e in LOG) if LOG else 0
        arrivals = {p: [dict(e, t=round(e["t"] - t0, 4)) for e in LOG if e["node"] == p] for p in path[1:]}
        out = {"seed": 1000 + attempt, "hops_to_owner": h, "found": found, "DEFAULT_TTL": ex.pn.DEFAULT_TTL,
               "shortest_path": path, "FIND_arrivals_on_path": arrivals,
               "total_FIND_deliveries": len(LOG), "first_deliveries": sum(e["first"] for e in LOG),
               "duplicate_deliveries": sum(not e["first"] for e in LOG),
               "first_arrival_ttl_histogram": {str(t): sum(1 for e in LOG if e["first"] and e["ttl"] == t)
                                               for t in range(ex.pn.DEFAULT_TTL + 1)}}
        break
    finally:
        net.close()
Path(sys.argv[1]).mkdir(parents=True, exist_ok=True)
(Path(sys.argv[1]) / "dfs_diag.json").write_text(json.dumps(out, indent=2))
print(json.dumps(out, indent=1)[:3000])
