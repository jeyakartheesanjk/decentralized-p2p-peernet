"""JK PeerNet V2 — MINE. The script's peernet.py with the problems my tests found fixed. Standard library only.

Same idea, same messages (HELLO, STORE, FIND, DATA), same CLI (peers / put / get / quit). What changed, and why:

  1. Forwarding no longer runs depth-first. V1 forwards synchronously, so a request often reaches a node first along
     a long detour with its TTL spent, the node marks it "seen", and the short path's copy is dropped as a duplicate
     (results/exp/dfs_diag.json). V2 forwards in background threads and remembers the BEST ttl seen per request:
     a later copy with more ttl left is processed again instead of being dropped.
  2. A publisher remembers its own STORE request, so the file does not echo back to it.
  3. FIND has a pending table. DATA is accepted only for a request this node sent and is still waiting for; the first
     verified reply completes it, later duplicates are ignored, and `get` waits and prints found / timed out.
  4. Joining introduces the new node to every peer it learns about, so peer tables are two-way (V1: node 7001 never
     learned about node 7003).
  5. Every message carries an HMAC-SHA256 tag made with a shared network key. A process without the key is rejected.
     (This is membership, not identity: anyone with the key is a peer. Real systems give each peer its own key pair.)
  6. Each node has a storage quota, and STORE is only accepted from a peer that knows the key.
  7. Peers that fail 3 times in a row are dropped from the peer table.
  8. Forwarding goes to at most FANOUT=4 random peers and the table is capped at 16 peers: my first V2 forwarded to
     every peer of a denser table and sent ~2,000 FIND messages per search at 50 nodes (results/exp/experiments_v2a.json).
     A node that says HELLO directly always gets a place (a random old entry makes room): with a hard cap, a late
     joiner whose bootstrap was full ended up in nobody's table (results/exp/experiments_v2b.json, N=50 seed 42).
  9. The listen queue is 128 instead of socketserver's default 5, which refused connections under bursts.
  10. The "\\n[data]" print shows a real new line, and "[store] Replicated" prints once per new file, not per copy.

Still an educational POC: plain TCP (no encryption), no NAT traversal, no DHT. Do not expose it to the Internet.
"""
import argparse
import base64
import hashlib
import hmac
import json
import os
import random
import socket
import socketserver
import threading
import uuid
from pathlib import Path

MAX_MESSAGE_BYTES = 2_000_000
MAX_CONTENT_BYTES = 1_000_000
DEFAULT_TTL = 4
STORAGE_QUOTA_BYTES = 20_000_000
GET_TIMEOUT = 5.0
MAX_FAILURES = 3
FANOUT = 4                                 # forward to at most this many random peers (the origin asks all of its peers)
MAX_PEERS = 16                             # peer-table cap, so gossip keeps the network sparse
LISTEN_BACKLOG = 128                       # socketserver's default listen queue is 5: bursts got "connection refused"
DEMO_KEY = "jk-peernet-demo-key"          # demo only: pass --network-key or JK_PEERNET_KEY for anything else


def sign(message, key):
    body = json.dumps({k: v for k, v in message.items() if k != "mac"}, sort_keys=True).encode("utf-8")
    return hmac.new(key, body, hashlib.sha256).hexdigest()


def send_message(host, port, message, timeout=3, key=None):
    if key is not None:
        message = dict(message, mac=sign(message, key))
    raw = json.dumps(message).encode("utf-8") + b"\n"
    if len(raw) > MAX_MESSAGE_BYTES:
        raise ValueError("Message is too large")

    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.sendall(raw)
        sock.shutdown(socket.SHUT_WR)
        chunks = []
        total = 0
        while True:
            part = sock.recv(65536)
            if not part:
                break
            total += len(part)
            if total > MAX_MESSAGE_BYTES:
                raise ValueError("Response is too large")
            chunks.append(part)

    if not chunks:
        return {}
    return json.loads(b"".join(chunks).decode("utf-8"))


class PeerNode:
    def __init__(self, host, port, storage_dir, network_key=None):
        self.host = host
        self.port = port
        self.address = (host, port)
        self.storage = Path(storage_dir)
        self.storage.mkdir(parents=True, exist_ok=True)
        self.key = (network_key or os.environ.get("JK_PEERNET_KEY") or DEMO_KEY).encode("utf-8")
        self.peers = set()
        self.failures = {}
        self.peer_lock = threading.Lock()
        self.best_ttl = {}                       # request_id -> highest ttl already handled
        self.seen_lock = threading.Lock()
        self.pending = {}                        # request_id -> {"event", "content_id", "data", "duplicates"}
        self.pending_lock = threading.Lock()
        self.server = None

    # ---- peers ---------------------------------------------------------------------------------------------
    def peer_dict(self):
        return {"host": self.host, "port": self.port}

    def add_peer(self, host, port, make_room=False):
        """make_room: a node that says HELLO to me directly always gets in, by replacing a random peer when the
        table is full. Without that, a late joiner whose bootstrap was full was in nobody's table (unreachable)."""
        try:
            port = int(port)
            if not host or port < 1 or port > 65535:
                return False
            if (host, port) == self.address:
                return False
            with self.peer_lock:
                new = (host, port) not in self.peers
                if new and len(self.peers) >= MAX_PEERS:
                    if not make_room:
                        return False
                    self.peers.discard(random.choice(sorted(self.peers)))
                self.peers.add((host, port))
                self.failures.pop((host, port), None)
            return new
        except (TypeError, ValueError):
            return False

    def peer_list(self):
        with self.peer_lock:
            snapshot = list(self.peers)
        return [{"host": h, "port": p} for h, p in snapshot]

    def peer_list_as_tuples(self):
        with self.peer_lock:
            return list(self.peers)

    def _failed(self, peer):
        with self.peer_lock:
            self.failures[peer] = self.failures.get(peer, 0) + 1
            if self.failures[peer] >= MAX_FAILURES:
                self.peers.discard(peer)
                self.failures.pop(peer, None)
                print(f"[peer] Dropped {peer[0]}:{peer[1]} after {MAX_FAILURES} failures")

    def send(self, host, port, message):
        return send_message(host, port, message, key=self.key)

    # ---- storage ---------------------------------------------------------------------------------------------
    def content_path(self, content_id):
        if (not isinstance(content_id, str) or len(content_id) != 64
                or any(c not in "0123456789abcdef" for c in content_id)):
            raise ValueError("Invalid SHA-256 content ID")
        return self.storage / content_id

    def used_bytes(self):
        return sum(p.stat().st_size for p in self.storage.iterdir() if p.is_file())

    def store_bytes(self, data):
        if len(data) > MAX_CONTENT_BYTES:
            raise ValueError("Content exceeds the 1 MB demo limit")
        content_id = hashlib.sha256(data).hexdigest()
        path = self.content_path(content_id)
        if not path.exists():
            if self.used_bytes() + len(data) > STORAGE_QUOTA_BYTES:
                raise ValueError("Storage quota reached")
            path.write_bytes(data)
        return content_id

    def read_content(self, content_id):
        path = self.content_path(content_id)
        if not path.exists():
            return None
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != content_id:
            raise ValueError("Stored content failed hash verification")
        return data

    # ---- forwarding ------------------------------------------------------------------------------------------
    def should_process(self, request_id, ttl):
        """True the first time, and again if this copy has more ttl left than any copy handled before."""
        with self.seen_lock:
            best = self.best_ttl.get(request_id)
            if best is not None and ttl <= best:
                return False
            self.best_ttl[request_id] = ttl
            if len(self.best_ttl) > 10_000:
                self.best_ttl.clear()
                self.best_ttl[request_id] = ttl
            return True

    def send_to_peers(self, message, exclude=None, wait=False, fanout=None):
        exclude = exclude or set()
        targets = [p for p in self.peer_list_as_tuples() if p not in exclude]
        if fanout is not None and len(targets) > fanout:
            targets = random.sample(targets, fanout)
        threads = []
        for peer in targets:
            t = threading.Thread(target=self._send_one, args=(peer, message), daemon=True)
            t.start()
            threads.append(t)
        if wait:
            for t in threads:
                t.join()

    def _send_one(self, peer, message):
        try:
            self.send(peer[0], peer[1], message)
        except (OSError, ValueError, json.JSONDecodeError):
            print(f"[peer] Could not contact {peer[0]}:{peer[1]}")
            self._failed(peer)

    # ---- joining ---------------------------------------------------------------------------------------------
    def exchange_peers(self, host, port):
        response = self.send(host, port, {"type": "HELLO", "peer": self.peer_dict()})
        if not response.get("ok"):
            raise OSError(response.get("error", "HELLO refused"))
        self.add_peer(host, port)
        learned = [(p.get("host"), p.get("port")) for p in response.get("peers", [])]
        for h, p in learned:
            if self.add_peer(h, p):
                try:                                         # introduce myself, so the table is two-way
                    r = self.send(h, int(p), {"type": "HELLO", "peer": self.peer_dict()})
                    for q in r.get("peers", []):
                        self.add_peer(q.get("host"), q.get("port"))
                except (OSError, ValueError, json.JSONDecodeError):
                    self._failed((h, int(p)))

    # ---- publish / get ---------------------------------------------------------------------------------------
    def publish_file(self, filename):
        data = Path(filename).read_bytes()
        content_id = self.store_bytes(data)
        request_id = str(uuid.uuid4())
        self.should_process(request_id, DEFAULT_TTL)       # remember my own STORE: no echo back to me
        message = {
            "type": "STORE",
            "content_id": content_id,
            "data": base64.b64encode(data).decode("ascii"),
            "ttl": DEFAULT_TTL,
            "request_id": request_id,
            "sender": self.peer_dict(),
        }
        self.send_to_peers(message, wait=True)
        print(f"[publish] Stored locally: {content_id}")
        print("[publish] Replication message sent to known peers")
        return content_id

    def request_content(self, content_id, timeout=GET_TIMEOUT):
        local = self.read_content(content_id)
        if local is not None:
            print("[find] Content already exists locally")
            return local
        request_id = str(uuid.uuid4())
        slot = {"event": threading.Event(), "content_id": content_id, "data": None, "duplicates": 0}
        with self.pending_lock:
            self.pending[request_id] = slot
        self.should_process(request_id, DEFAULT_TTL)
        message = {
            "type": "FIND",
            "content_id": content_id,
            "request_id": request_id,
            "ttl": DEFAULT_TTL,
            "origin": self.peer_dict(),
            "sender": self.peer_dict(),
        }
        print(f"[find] Searching peers for {content_id}")
        self.send_to_peers(message)
        ok = slot["event"].wait(timeout)
        with self.pending_lock:
            self.pending.pop(request_id, None)
        if ok:
            print(f"[find] Found and verified {content_id}")
            return slot["data"]
        print(f"[find] Timed out after {timeout:.0f} s: no reachable peer has {content_id}")
        return None

    # ---- incoming --------------------------------------------------------------------------------------------
    def handle(self, message):
        mac = message.get("mac", "")
        if not isinstance(mac, str) or not hmac.compare_digest(mac, sign(message, self.key)):
            return {"ok": False, "error": "Not a member of this network (bad or missing network key)"}
        kind = message.get("type")

        if kind == "HELLO":
            peer = message.get("peer", {})
            self.add_peer(peer.get("host"), peer.get("port"), make_room=True)
            return {"ok": True, "peers": self.peer_list()}

        if kind == "STORE":
            content_id = message.get("content_id")
            try:
                data = base64.b64decode(message.get("data", ""), validate=True)
                if hashlib.sha256(data).hexdigest() != content_id:
                    return {"ok": False, "error": "Hash mismatch"}
                is_new = not self.content_path(content_id).exists()
                self.store_bytes(data)
                sender = message.get("sender", {})
                self.add_peer(sender.get("host"), sender.get("port"))
                ttl = int(message.get("ttl", 0))
                request_id = message.get("request_id", "")
                if self.should_process(request_id, ttl) and ttl > 0:
                    forwarded = dict(message)
                    forwarded.pop("mac", None)
                    forwarded["ttl"] = ttl - 1
                    forwarded["sender"] = self.peer_dict()
                    self.send_to_peers(forwarded, exclude={(sender.get("host"), sender.get("port"))},
                                       fanout=FANOUT)
                if is_new:                                   # V1 printed this again for every duplicate copy
                    print(f"[store] Replicated content {content_id}")
                return {"ok": True}
            except (ValueError, TypeError, OSError) as exc:
                return {"ok": False, "error": str(exc)}

        if kind == "FIND":
            content_id = message.get("content_id")
            request_id = message.get("request_id", "")
            origin = message.get("origin", {})
            sender = message.get("sender", {})
            ttl = int(message.get("ttl", 0))
            if not self.should_process(request_id, ttl):
                return {"ok": True, "duplicate": True}
            try:
                data = self.read_content(content_id)
            except ValueError:
                data = None

            if data is not None:
                reply = {"type": "DATA", "content_id": content_id,
                         "data": base64.b64encode(data).decode("ascii"), "request_id": request_id,
                         "from": self.peer_dict()}
                threading.Thread(target=self._reply, args=(origin, reply, content_id), daemon=True).start()
                return {"ok": True, "found": True}

            if ttl > 0:
                forwarded = dict(message)
                forwarded.pop("mac", None)
                forwarded["ttl"] = ttl - 1
                forwarded["sender"] = self.peer_dict()
                self.send_to_peers(forwarded, exclude={(sender.get("host"), sender.get("port"))},
                                   fanout=FANOUT)
            return {"ok": True, "found": False}

        if kind == "DATA":
            content_id = message.get("content_id")
            request_id = message.get("request_id", "")
            with self.pending_lock:
                slot = self.pending.get(request_id)
                if slot is None or slot["content_id"] != content_id:
                    return {"ok": False, "error": "Unsolicited DATA: no pending request"}
                if slot.get("claimed"):
                    slot["duplicates"] += 1
                    return {"ok": True, "duplicate": True}
                slot["claimed"] = True                       # the first reply wins; checked and set under one lock
            try:
                data = base64.b64decode(message.get("data", ""), validate=True)
                if hashlib.sha256(data).hexdigest() != content_id:
                    slot["claimed"] = False                  # a bad reply must not block a good one
                    return {"ok": False, "error": "Hash mismatch"}
                saved_id = self.store_bytes(data)
                if saved_id != content_id:
                    return {"ok": False, "error": "Unexpected content ID"}
                output = Path("downloads") / content_id
                output.parent.mkdir(parents=True, exist_ok=True)
                output.write_bytes(data)
                slot["data"] = data
                slot["event"].set()
                frm = message.get("from", {})
                print(f"\n[data] Received and verified: {output} (from {frm.get('host')}:{frm.get('port')})")
                return {"ok": True}
            except (ValueError, OSError) as exc:
                return {"ok": False, "error": str(exc)}

        return {"ok": False, "error": "Unknown message type"}

    def _reply(self, origin, reply, content_id):
        try:
            self.send(origin["host"], int(origin["port"]), reply)
            print(f"[find] Served {content_id} to origin")
        except (KeyError, OSError, ValueError, json.JSONDecodeError):
            print("[find] Could not reach the requesting peer")

    def start(self):
        node = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                raw = self.rfile.readline(MAX_MESSAGE_BYTES + 1)
                if not raw or len(raw) > MAX_MESSAGE_BYTES:
                    return
                try:
                    message = json.loads(raw.decode("utf-8"))
                    response = node.handle(message)
                except Exception as exc:
                    response = {"ok": False, "error": str(exc)}
                self.wfile.write(json.dumps(response).encode("utf-8") + b"\n")

        class ThreadedServer(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True
            request_queue_size = LISTEN_BACKLOG

        self.server = ThreadedServer((self.host, self.port), Handler)
        print(f"[node] Listening on {self.host}:{self.port}")
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        if self.server:
            self.server.shutdown()
            self.server.server_close()


def main():
    parser = argparse.ArgumentParser(description="JK PeerNet V2 demo node")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--storage", default=None)
    parser.add_argument("--bootstrap", default=None)
    parser.add_argument("--network-key", default=None)
    args = parser.parse_args()

    storage = args.storage or f"peer-data-{args.port}"
    node = PeerNode(args.host, args.port, storage, args.network_key)
    node.start()

    if args.bootstrap:
        bootstrap_host, bootstrap_port = args.bootstrap.rsplit(":", 1)
        try:
            node.exchange_peers(bootstrap_host, int(bootstrap_port))
            print(f"[node] Joined through {args.bootstrap}")
        except OSError as exc:
            print(f"[node] Bootstrap connection failed: {exc}")

    print("\nCommands:")
    print("  peers                 show known peers")
    print("  put PATH              publish a small file")
    print("  get SHA256            search for content (waits up to 5 s)")
    print("  quit                  stop this node\n")

    try:
        while True:
            command = input("peernet> ").strip()
            if not command:
                continue
            if command == "peers":
                for peer in node.peer_list():
                    print(f"  {peer['host']}:{peer['port']}")
            elif command.startswith("put "):
                filename = command[4:].strip().strip('"')
                try:
                    node.publish_file(filename)
                except (OSError, ValueError) as exc:
                    print(f"[error] {exc}")
            elif command.startswith("get "):
                content_id = command[4:].strip()
                try:
                    node.request_content(content_id)
                except (OSError, ValueError) as exc:
                    print(f"[error] {exc}")
            elif command == "quit":
                break
            else:
                print("Unknown command")
    except KeyboardInterrupt:
        pass
    finally:
        node.close()
        print("[node] Stopped")


if __name__ == "__main__":
    main()
