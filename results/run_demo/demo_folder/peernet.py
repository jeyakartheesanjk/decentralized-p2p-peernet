import argparse
import base64
import hashlib
import json
import socket
import socketserver
import threading
import uuid
from pathlib import Path

MAX_MESSAGE_BYTES = 2_000_000
MAX_CONTENT_BYTES = 1_000_000
DEFAULT_TTL = 4


def send_message(host, port, message, timeout=3):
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
    def __init__(self, host, port, storage_dir):
        self.host = host
        self.port = port
        self.address = (host, port)
        self.storage = Path(storage_dir)
        self.storage.mkdir(parents=True, exist_ok=True)
        self.peers = set()
        self.peer_lock = threading.Lock()
        self.seen_requests = set()
        self.seen_lock = threading.Lock()
        self.server = None

    def peer_dict(self):
        return {"host": self.host, "port": self.port}

    def add_peer(self, host, port):
        try:
            port = int(port)
            if not host or port < 1 or port > 65535:
                return
            if (host, port) == self.address:
                return
            with self.peer_lock:
                self.peers.add((host, port))
        except (TypeError, ValueError):
            return

    def peer_list(self):
        with self.peer_lock:
            snapshot = list(self.peers)
        return [{"host": h, "port": p} for h, p in snapshot]

    def peer_list_as_tuples(self):
        with self.peer_lock:
            return list(self.peers)

    def content_path(self, content_id):
        if (not isinstance(content_id, str) or len(content_id) != 64
                or any(c not in "0123456789abcdef" for c in content_id)):
            raise ValueError("Invalid SHA-256 content ID")
        return self.storage / content_id

    def store_bytes(self, data):
        if len(data) > MAX_CONTENT_BYTES:
            raise ValueError("Content exceeds the 1 MB demo limit")
        content_id = hashlib.sha256(data).hexdigest()
        path = self.content_path(content_id)
        if not path.exists():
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

    def remember_request(self, request_id):
        with self.seen_lock:
            if request_id in self.seen_requests:
                return False
            self.seen_requests.add(request_id)
            if len(self.seen_requests) > 10_000:
                self.seen_requests.clear()
                self.seen_requests.add(request_id)
            return True

    def send_to_peers(self, message, exclude=None):
        exclude = exclude or set()
        for host, port in self.peer_list_as_tuples():
            if (host, port) in exclude:
                continue
            try:
                send_message(host, port, message)
            except (OSError, ValueError, json.JSONDecodeError):
                print(f"[peer] Could not contact {host}:{port}")

    def exchange_peers(self, host, port):
        response = send_message(
            host, port, {"type": "HELLO", "peer": self.peer_dict()}
        )
        for peer in response.get("peers", []):
            self.add_peer(peer.get("host"), peer.get("port"))
        self.add_peer(host, port)

    def publish_file(self, filename):
        data = Path(filename).read_bytes()
        content_id = self.store_bytes(data)
        message = {
            "type": "STORE",
            "content_id": content_id,
            "data": base64.b64encode(data).decode("ascii"),
            "ttl": DEFAULT_TTL,
            "request_id": str(uuid.uuid4()),
            "sender": self.peer_dict(),
        }
        self.send_to_peers(message)
        print(f"[publish] Stored locally: {content_id}")
        print("[publish] Replication message sent to known peers")
        return content_id

    def request_content(self, content_id):
        local = self.read_content(content_id)
        if local is not None:
            print("[find] Content already exists locally")
            return local
        request_id = str(uuid.uuid4())
        message = {
            "type": "FIND",
            "content_id": content_id,
            "request_id": request_id,
            "ttl": DEFAULT_TTL,
            "origin": self.peer_dict(),
            "sender": self.peer_dict(),
        }
        self.remember_request(request_id)
        self.send_to_peers(message)
        print(f"[find] Searching peers for {content_id}")
        print("[find] Waiting for a peer to send the content")
        return None

    def handle(self, message):
        kind = message.get("type")

        if kind == "HELLO":
            peer = message.get("peer", {})
            self.add_peer(peer.get("host"), peer.get("port"))
            return {"ok": True, "peers": self.peer_list()}

        if kind == "STORE":
            content_id = message.get("content_id")
            try:
                data = base64.b64decode(message.get("data", ""), validate=True)
                if hashlib.sha256(data).hexdigest() != content_id:
                    return {"ok": False, "error": "Hash mismatch"}
                self.store_bytes(data)
                sender = message.get("sender", {})
                self.add_peer(sender.get("host"), sender.get("port"))
                ttl = int(message.get("ttl", 0))
                request_id = message.get("request_id", "")
                if ttl > 0 and self.remember_request(request_id):
                    forwarded = dict(message)
                    forwarded["ttl"] = ttl - 1
                    forwarded["sender"] = self.peer_dict()
                    self.send_to_peers(
                        forwarded,
                        exclude={(sender.get("host"), sender.get("port"))},
                    )
                print(f"[store] Replicated content {content_id}")
                return {"ok": True}
            except (ValueError, TypeError, OSError) as exc:
                return {"ok": False, "error": str(exc)}

        if kind == "FIND":
            content_id = message.get("content_id")
            request_id = message.get("request_id", "")
            origin = message.get("origin", {})
            sender = message.get("sender", {})
            if not self.remember_request(request_id):
                return {"ok": True, "duplicate": True}
            try:
                data = self.read_content(content_id)
            except ValueError:
                data = None

            if data is not None:
                try:
                    send_message(
                        origin["host"], int(origin["port"]),
                        {
                            "type": "DATA",
                            "content_id": content_id,
                            "data": base64.b64encode(data).decode("ascii"),
                            "request_id": request_id,
                        },
                    )
                    print(f"[find] Served {content_id} to origin")
                except (KeyError, OSError, ValueError):
                    print("[find] Could not reach the requesting peer")
                return {"ok": True, "found": True}

            ttl = int(message.get("ttl", 0))
            if ttl > 0:
                forwarded = dict(message)
                forwarded["ttl"] = ttl - 1
                forwarded["sender"] = self.peer_dict()
                self.send_to_peers(
                    forwarded,
                    exclude={(sender.get("host"), sender.get("port"))},
                )
            return {"ok": True, "found": False}

        if kind == "DATA":
            content_id = message.get("content_id")
            try:
                data = base64.b64decode(message.get("data", ""), validate=True)
                if hashlib.sha256(data).hexdigest() != content_id:
                    return {"ok": False, "error": "Hash mismatch"}
                saved_id = self.store_bytes(data)
                if saved_id != content_id:
                    return {"ok": False, "error": "Unexpected content ID"}
                output = Path("downloads") / content_id
                output.parent.mkdir(parents=True, exist_ok=True)
                output.write_bytes(data)
                print(f"\\n[data] Received and verified: {output}")
                return {"ok": True}
            except (ValueError, OSError) as exc:
                return {"ok": False, "error": str(exc)}

        return {"ok": False, "error": "Unknown message type"}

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

        self.server = ThreadedServer((self.host, self.port), Handler)
        print(f"[node] Listening on {self.host}:{self.port}")
        threading.Thread(
            target=self.server.serve_forever, daemon=True
        ).start()

    def close(self):
        if self.server:
            self.server.shutdown()
            self.server.server_close()


def main():
    parser = argparse.ArgumentParser(description="JK PeerNet demo node")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--storage", default=None)
    parser.add_argument("--bootstrap", default=None)
    args = parser.parse_args()

    storage = args.storage or f"peer-data-{args.port}"
    node = PeerNode(args.host, args.port, storage)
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
    print("  get SHA256            search for content")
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
