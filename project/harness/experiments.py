"""MINE: experiments on the script's peernet.py, imported unchanged.

Every node is a real PeerNode with its own TCP listener on 127.0.0.1 (ports 17xxx, away from the demo's 7001-7003)
and its own storage folder. The only thing added is a counter: peernet.send_message is wrapped so every message the
script sends is counted by type. Nothing in the script's logic is changed.

Usage: python3 harness/experiments.py RESULTS_DIR [V]   (V = "v1" for the script, "v2" for my version)
"""
import base64
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import random
import shutil
import socket
import sys
import tempfile
import threading
import time
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = Path(sys.argv[1]).resolve()
VER = sys.argv[2] if len(sys.argv) > 2 else "v1"
SRC = HERE.parent / ("jk-peernet/peernet.py" if VER == "v1" else "jk-peernet-v2/peernet_v2.py")


def load():
    spec = importlib.util.spec_from_file_location("pn_" + VER, SRC)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


pn = load()
REAL_SEND = pn.send_message
SENT = Counter()
SENT_LOCK = threading.Lock()


def counted(host, port, message, timeout=3, **kw):
    with SENT_LOCK:
        SENT[message.get("type", "?")] += 1
    return REAL_SEND(host, port, message, timeout, **kw)


pn.send_message = counted
NEXT_PORT = [17100 if VER == "v1" else 27100]   # separate ranges, so v1 and v2 can run at once


class Net:
    """A set of running nodes in one temp folder (the DATA handler writes ./downloads, so we chdir there)."""

    def __init__(self, name):
        self.dir = Path(tempfile.mkdtemp(prefix=f"peernet-{VER}-{name}-"))
        os.chdir(self.dir)
        self.nodes = []
        self.out = io.StringIO()
        self._real = sys.stdout
        sys.stdout = self.out                       # node threads print too: capture them all, for every thread

    def add(self, bootstrap=None, **kw):
        port = NEXT_PORT[0]; NEXT_PORT[0] += 1
        n = pn.PeerNode("127.0.0.1", port, str(self.dir / f"peer-data-{port}"), **kw)
        n.start()
        if bootstrap is not None:
            n.exchange_peers("127.0.0.1", bootstrap.port)
        self.nodes.append(n)
        return n

    def run(self, fn, *a, settle=0.6):
        r = fn(*a)
        time.sleep(settle)
        return r

    def holders(self, cid):
        return [n.port for n in self.nodes if (n.storage / cid).exists()]

    def close(self):
        for n in self.nodes:
            with contextlib.suppress(Exception):
                n.close()
        time.sleep(0.3)
        sys.stdout = self._real
        os.chdir(HERE)
        shutil.rmtree(self.dir, ignore_errors=True)

    def lines(self, needle):
        return sum(needle in ln for ln in self.out.getvalue().splitlines())


def reset():
    with SENT_LOCK:
        SENT.clear()


def snap():
    with SENT_LOCK:
        return dict(SENT)


def raw_send(port, message, key=None):
    """An outsider: one JSON line over plain TCP, no peernet code involved. With key= (V2 only) the message is
    signed with the network key, i.e. it comes from a member."""
    if key is not None:
        message = dict(message, mac=pn.sign(message, key))
    with socket.create_connection(("127.0.0.1", port), timeout=5) as s:
        s.sendall(json.dumps(message).encode() + b"\n")
        s.shutdown(socket.SHUT_WR)
        data = b""
        while chunk := s.recv(65536):
            data += chunk
    return json.loads(data or b"{}")


def hops(net, src, dst):
    """Hops from src to dst over the directed peer tables (who knows whom), or None if unreachable."""
    by_port = {n.port: n for n in net.nodes}
    seen, frontier, d = {src.port}, [src.port], 0
    while frontier:
        if dst.port in frontier:
            return d
        d += 1
        nxt = []
        for p in frontier:
            for _, q in by_port[p].peer_list_as_tuples():
                if q in by_port and q not in seen:
                    seen.add(q); nxt.append(q)
        frontier = nxt
    return None


def three():
    """The script's demo topology: 7002 joins via 7001, 7003 joins via 7002."""
    net = Net("three")
    a = net.add(); b = net.add(a); c = net.add(b)
    return net, a, b, c


def exp_echo():
    net, a, b, c = three()
    try:
        tables = {f"node{i}": sorted(p for _, p in n.peer_list_as_tuples()) for i, n in enumerate((a, b, c), 1)}
        Path(net.dir / "hello.txt").write_text("Hello from a decentralized peer network.\n")
        reset()
        cid = net.run(a.publish_file, str(net.dir / "hello.txt"), settle=1.0)
        store_msgs = snap().get("STORE", 0)
        return {"ports": [a.port, b.port, c.port], "peer_tables": tables, "content_id": cid,
                "STORE_messages_for_one_put": store_msgs, "replicas": len(net.holders(cid)),
                "store_log_lines": net.lines("[store] Replicated"),
                "note": "3 nodes need 2 deliveries; every extra STORE is an echo"}
    finally:
        net.close()


def exp_duplicate_data():
    net, a, b, c = three()
    try:
        data = b"Hello from a decentralized peer network.\n"
        cid = a.store_bytes(data); b.store_bytes(data)                       # 2 replicas, node 3 has none
        reset()
        net.run(c.request_content, cid, settle=1.5)
        s = snap()
        return {"FIND_messages": s.get("FIND", 0), "DATA_messages_to_origin": s.get("DATA", 0),
                "data_log_lines_at_origin": net.lines("[data] Received"), "origin_has_it": (c.storage / cid).exists()}
    finally:
        net.close()


def exp_tamper():
    net, a, b, c = three()
    try:
        data = b"original bytes\n"
        cid = a.store_bytes(data); b.store_bytes(data)
        (b.storage / cid).write_bytes(b"tampered bytes\n")                 # corrupt node 2's replica on disk
        reset()
        net.run(c.request_content, cid, settle=1.5)
        one_bad = {"DATA_messages": snap().get("DATA", 0), "origin_got_original": (c.storage / cid).exists()
                   and (c.storage / cid).read_bytes() == data}
        (c.storage / cid).unlink(missing_ok=True)
        (a.storage / cid).write_bytes(b"tampered too\n")                   # now every replica is bad
        reset()
        net.run(c.request_content, cid, settle=1.5)
        all_bad = {"DATA_messages": snap().get("DATA", 0), "origin_has_it": (c.storage / cid).exists()}
        return {"one_corrupt_replica": one_bad, "all_replicas_corrupt": all_bad}
    finally:
        net.close()


def exp_outsider():
    """Messages from a process that never joined: forged, unsolicited, and bulk STORE."""
    net, a, b, c = three()
    try:
        res = {}
        good = b"real content\n"; cid = hashlib.sha256(good).hexdigest()
        r = raw_send(c.port, {"type": "DATA", "content_id": cid, "data": base64.b64encode(b"evil\n").decode(),
                              "request_id": "x"})
        res["forged_DATA_wrong_bytes"] = r
        planted = b"nobody asked for this file\n"; pcid = hashlib.sha256(planted).hexdigest()
        r = raw_send(c.port, {"type": "DATA", "content_id": pcid, "data": base64.b64encode(planted).decode(),
                              "request_id": "never-sent"})
        res["unsolicited_DATA"] = {"reply": r, "written_to_downloads": (net.dir / "downloads" / pcid).exists()}
        reset()
        n, size = 8, 900_000
        rng = random.Random(5)
        for i in range(n):
            blob = rng.randbytes(size)
            raw_send(a.port, {"type": "STORE", "content_id": hashlib.sha256(blob).hexdigest(),
                              "data": base64.b64encode(blob).decode(), "ttl": 4, "request_id": f"bulk-{i}",
                              "sender": {"host": "127.0.0.1", "port": 9}})
        time.sleep(1.5)
        disk = {f"node{i}": sum(f.stat().st_size for f in n_.storage.iterdir())
                for i, n_ in enumerate((a, b, c), 1)}
        res["bulk_STORE"] = {"files_sent": n, "bytes_each": size, "bytes_on_disk_per_node": disk,
                             "STORE_messages_forwarded": snap().get("STORE", 0),
                             "fake_sender_port_9_added_as_peer": ("127.0.0.1", 9) in a.peer_list_as_tuples()}
        if hasattr(pn, "sign"):                                            # V2: the same tricks from a member
            key = pn.DEMO_KEY.encode()
            planted2 = b"a member pushes a file nobody asked for\n"; p2 = hashlib.sha256(planted2).hexdigest()
            r = raw_send(c.port, {"type": "DATA", "content_id": p2, "data": base64.b64encode(planted2).decode(),
                                  "request_id": "never-sent"}, key=key)
            res["member_unsolicited_DATA"] = {"reply": r, "written_to_downloads": (net.dir / "downloads" / p2).exists()}
            ok = 0; errors = Counter()
            for i in range(30):
                blob = rng.randbytes(size)
                r = raw_send(a.port, {"type": "STORE", "content_id": hashlib.sha256(blob).hexdigest(),
                                      "data": base64.b64encode(blob).decode(), "ttl": 0, "request_id": f"m-{i}",
                                      "sender": {"host": "127.0.0.1", "port": b.port}}, key=key)
                ok += bool(r.get("ok")); errors[r.get("error", "")] += not r.get("ok")
            res["member_bulk_STORE"] = {"files_sent": 30, "bytes_each": size, "accepted": ok,
                                        "errors": {k: v for k, v in errors.items() if k},
                                        "bytes_on_disk_node1": sum(f.stat().st_size for f in a.storage.iterdir()),
                                        "quota": pn.STORAGE_QUOTA_BYTES}
        return res
    finally:
        net.close()


def exp_scale(N, seed, ttl=None):
    """N nodes; each new node bootstraps from a random earlier node (seeded), as in the script's join."""
    rng = random.Random(seed)
    net = Net(f"scale{N}")
    if ttl is not None:
        pn.DEFAULT_TTL = ttl
    try:
        t0 = time.time()
        for i in range(N):
            net.add(rng.choice(net.nodes) if net.nodes else None)
        join_s = time.time() - t0
        sizes = [len(n.peer_list_as_tuples()) for n in net.nodes]
        pub = rng.choice(net.nodes)
        p = net.dir / "file.txt"; p.write_text(f"file for N={N}\n")
        reset(); t0 = time.time()
        cid = net.run(pub.publish_file, str(p), settle=2.0)
        put_s = time.time() - t0
        store = snap().get("STORE", 0)
        cover = len(net.holders(cid))
        # FIND: content placed on exactly one node (no replication), requested by every other node in turn (sample)
        data = f"needle for N={N}\n".encode()
        owner = rng.choice(net.nodes); ncid = owner.store_bytes(data)
        asks = [n for n in net.nodes if n is not owner]
        rng.shuffle(asks); asks = asks[:10]
        found = 0; find_msgs = []; dupes = 0; per_ask = []
        for q in asks:
            (q.storage / ncid).unlink(missing_ok=True)
            reset()
            before = net.lines("[data] Received")
            net.run(q.request_content, ncid, settle=2.0)
            s = snap(); find_msgs.append(s.get("FIND", 0))
            got = net.lines("[data] Received") - before
            ok = (q.storage / ncid).exists()
            found += ok; dupes += max(0, got - 1)
            per_ask.append({"hops_to_owner": hops(net, q, owner), "found": ok, "FIND_messages": s.get("FIND", 0)})
            for n in net.nodes:                                           # forget the copy for the next asker
                if n is not owner:
                    (n.storage / ncid).unlink(missing_ok=True)
        fails = net.lines("[peer] Could not contact")
        return {"N": N, "ttl": pn.DEFAULT_TTL, "join_s": round(join_s, 2), "peer_table_min": min(sizes),
                "peer_table_median": sorted(sizes)[len(sizes) // 2], "peer_table_max": max(sizes),
                "put_s": round(put_s, 2), "STORE_messages": store, "replicas": cover,
                "replica_coverage": round(cover / N, 3), "find_asks": len(asks), "find_success": found,
                "FIND_messages_avg": round(sum(find_msgs) / len(find_msgs), 1), "duplicate_DATA": dupes,
                "could_not_contact_lines": fails, "per_ask": per_ask,
                "nodes_reachable_from_publisher": sum(hops(net, pub, n) is not None for n in net.nodes)}
    finally:
        pn.DEFAULT_TTL = 4
        net.close()


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    res = {"version": VER, "code": str(SRC.relative_to(HERE.parent)), "python": sys.version.split()[0]}
    for name, fn in (("echo", exp_echo), ("duplicate_data", exp_duplicate_data), ("tamper", exp_tamper),
                     ("outsider", exp_outsider)):
        res[name] = fn(); print(name, json.dumps(res[name]), flush=True)
    res["scale"] = []
    for N in (5, 10, 20, 50):
        for seed in (42, 43, 44):                                         # three different random networks
            r = exp_scale(N, seed=seed); r["seed"] = seed
            res["scale"].append(r); print("scale", json.dumps(r), flush=True)
    res["ttl_sweep_N50"] = []
    for ttl in (1, 2, 3, 4, 6):
        r = exp_scale(50, seed=42, ttl=ttl); res["ttl_sweep_N50"].append(r); print("ttl", json.dumps(r), flush=True)
    (OUT / f"experiments_{VER}.json").write_text(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
