"""MINE: why does V2 sometimes miss a file that is only 1-2 hops away?

Same 50-node test as experiments.py (seeds 42, 43, 44), on peernet_v2.py, recording for every search:
  - in_degree: how many nodes have the owner in their peer table (only they can forward a FIND to it)
  - owner_got_find: did any copy of the FIND reach the owner at all
Run once with V2's FANOUT=4, and once forwarding to every peer (FANOUT=None, tables still capped at 16).

Usage: python3 harness/v2_gossip_diag.py OUT_DIR
"""
import json
import random
import sys
from pathlib import Path

OUT_DIR = Path(sys.argv[1]).resolve()
sys.argv = [sys.argv[0], str(OUT_DIR), "v2"]
sys.path.insert(0, str(Path(__file__).resolve().parent))
import experiments as X  # noqa: E402

pn = X.pn
ARRIVALS = {}                                   # (port, request_id) -> count of FIND copies received
REAL_HANDLE = pn.PeerNode.handle


def handle(self, message):
    if message.get("type") == "FIND":
        k = (self.port, message.get("request_id"))
        ARRIVALS[k] = ARRIVALS.get(k, 0) + 1
    return REAL_HANDLE(self, message)


pn.PeerNode.handle = handle


def run(N, seed, fanout):
    pn.FANOUT = fanout
    rng = random.Random(seed)
    net = X.Net(f"gossip{N}-{seed}-{fanout}")
    try:
        for _ in range(N):
            net.add(rng.choice(net.nodes) if net.nodes else None)
        pub = rng.choice(net.nodes)                                   # same rng draws as exp_scale
        p = net.dir / "file.txt"; p.write_text(f"file for N={N}\n")
        net.run(pub.publish_file, str(p), settle=2.0)
        data = f"needle for N={N}\n".encode()
        owner = rng.choice(net.nodes); ncid = owner.store_bytes(data)
        asks = [n for n in net.nodes if n is not owner]
        rng.shuffle(asks); asks = asks[:10]
        rows = []
        for q in asks:
            (q.storage / ncid).unlink(missing_ok=True)
            X.reset()
            before = set(ARRIVALS)
            net.run(q.request_content, ncid, settle=2.0)
            s = X.snap()
            rid = [k[1] for k in ARRIVALS if k not in before]
            got = any(ARRIVALS.get((owner.port, r), 0) for r in set(rid))
            indeg = sum((owner.host, owner.port) in n.peer_list_as_tuples() for n in net.nodes if n is not owner)
            rows.append({"found": (q.storage / ncid).exists(), "hops_to_owner": X.hops(net, q, owner),
                         "owner_in_degree": indeg, "owner_got_find": got, "FIND_messages": s.get("FIND", 0)})
            for n in net.nodes:
                if n is not owner:
                    (n.storage / ncid).unlink(missing_ok=True)
        return {"N": N, "seed": seed, "fanout": fanout, "found": sum(r["found"] for r in rows), "asks": len(rows),
                "FIND_messages_avg": round(sum(r["FIND_messages"] for r in rows) / len(rows), 1), "per_ask": rows}
    finally:
        net.close()


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    res = []
    for fanout in (4, None):
        for seed in (42, 43, 44):
            r = run(50, seed, fanout); res.append(r)
            print("gossip", json.dumps({k: v for k, v in r.items() if k != "per_ask"}), flush=True)
    (OUT_DIR / "v2_gossip_diag.json").write_text(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
