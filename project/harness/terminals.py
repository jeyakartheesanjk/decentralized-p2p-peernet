"""MINE: drive the script's three-terminal demo for real.

Each node is a separate `python3 peernet.py ...` process, started exactly as the script says, in one fresh demo
folder (like three terminal windows opened in the same jk-peernet folder). Commands are typed into each node's stdin;
every line a node prints is captured with a timestamp. PYTHONUNBUFFERED=1 only makes the output arrive in real time;
the script's code is not changed.

Usage: python3 harness/terminals.py OUT_DIR [v1|v2]     (v1 = the script's peernet.py, v2 = my peernet_v2.py)
"""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
VER = sys.argv[2] if len(sys.argv) > 2 else "v1"
CODE = HERE.parent / ("jk-peernet/peernet.py" if VER == "v1" else "jk-peernet-v2/peernet_v2.py")
PROG = CODE.name
GET_WAIT = 3.0 if VER == "v1" else 6.0           # v2's get waits for the answer (up to 5 s)
OUT = Path(sys.argv[1]).resolve()
DEMO = OUT / "demo_folder"                       # the folder the three "terminals" share
PY = os.environ.get("PY", "python3")
T0 = time.time()
LOG = []                                          # (t, who, text)
lock = threading.Lock()


def log(who, text):
    with lock:
        LOG.append((round(time.time() - T0, 3), who, text))


class Terminal:
    def __init__(self, name, args):
        self.name, self.args = name, args
        self.start()

    def start(self):
        log(self.name, f"$ python3 {PROG} " + " ".join(self.args))
        self.p = subprocess.Popen([PY, PROG, *self.args], cwd=DEMO, stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
                                  env={**os.environ, "PYTHONUNBUFFERED": "1"})
        self.lines = []
        threading.Thread(target=self.pump, daemon=True).start()

    def pump(self):
        buf = ""
        while True:
            ch = self.p.stdout.read(1)
            if not ch:
                break
            buf += ch
            if ch == "\n" or buf.endswith("peernet> "):
                text = buf.rstrip("\n")
                # input()'s prompt is written without a newline: keep it on its own transcript line
                if text and text != "peernet> " and text.startswith("peernet> "):
                    text = text[len("peernet> "):]
                if text != "peernet> ":
                    log(self.name, text)
                    self.lines.append(text)
                buf = ""

    def type(self, cmd, wait=1.5):
        log(self.name, "peernet> " + cmd)
        self.p.stdin.write(cmd + "\n")
        self.p.stdin.flush()
        time.sleep(wait)

    def quit(self, wait=1.0):
        self.type("quit", wait)
        self.p.wait(timeout=10)


def shell(cmd, wait=0.3):
    """Run a shell command in the demo folder, the way the script does between steps."""
    log("shell", "$ " + cmd)
    r = subprocess.run(cmd, shell=True, cwd=DEMO, capture_output=True, text=True)
    for ln in (r.stdout + r.stderr).splitlines():
        log("shell", ln)
    time.sleep(wait)
    return r.stdout


def listing():
    return {d.name: sorted(f.name for f in d.iterdir()) for d in sorted(DEMO.iterdir()) if d.is_dir()}


def main():
    if OUT.exists():
        shutil.rmtree(OUT)
    DEMO.mkdir(parents=True)
    shutil.copy(CODE, DEMO / PROG)
    facts = {"version": VER, "python": subprocess.run([PY, "--version"], capture_output=True, text=True).stdout.strip()}
    shell(f"python3 -m py_compile {PROG} && echo compiled OK")

    # 22:00-25:00 RUN THREE NODES
    t1 = Terminal("node 7001", ["--port", "7001"]); time.sleep(1.0)
    t2 = Terminal("node 7002", ["--port", "7002", "--bootstrap", "127.0.0.1:7001"]); time.sleep(1.0)
    t3 = Terminal("node 7003", ["--port", "7003", "--bootstrap", "127.0.0.1:7002"]); time.sleep(1.0)
    peers = {}
    for t in (t1, t2, t3):
        n0 = len(t.lines)
        t.type("peers", 0.8)
        peers[t.name] = [ln.strip() for ln in t.lines[n0:] if ln.startswith("  ")]
    facts["peers_after_join"] = peers

    # 25:00-29:00 DEMO 1: PUBLISH AND REPLICATE
    shell('echo "Hello from a decentralized peer network." > hello.txt')
    n0 = len(t1.lines)
    t1.type("put hello.txt", 3.0)
    cid = next(ln.split(": ")[1] for ln in t1.lines[n0:] if ln.startswith("[publish] Stored locally"))
    facts["content_id"] = cid
    facts["sha256_of_hello_txt"] = hashlib.sha256((DEMO / "hello.txt").read_bytes()).hexdigest()
    shell("ls peer-data-7001"); shell("ls peer-data-7002"); shell("ls peer-data-7003")
    shell(f"sha256sum peer-data-7001/{cid}"); shell(f"sha256sum peer-data-7002/{cid}")
    shell(f"sha256sum peer-data-7003/{cid}")
    facts["store_lines_after_put"] = {t.name: sum(ln.startswith("[store] Replicated") for ln in t.lines)
                                      for t in (t1, t2, t3)}
    facts["dirs_after_put"] = listing()

    # 29:00-33:00 DEMO 2: SEARCH THROUGH THE NETWORK
    t3.quit()
    shell(f"rm peer-data-7003/{cid}")
    shell("ls peer-data-7003")
    t3 = Terminal("node 7003", ["--port", "7003", "--bootstrap", "127.0.0.1:7002"]); time.sleep(1.0)
    n0 = len(t3.lines)
    t3.type("peers", 0.8)
    facts["peers_7003_after_restart"] = [ln.strip() for ln in t3.lines[n0:] if ln.startswith("  ")]
    n0 = len(t3.lines)
    served0 = {t.name: sum("[find] Served" in ln for ln in t.lines) for t in (t1, t2)}
    t3.type(f"get {cid}", GET_WAIT)
    facts["get_output_7003"] = t3.lines[n0:]
    facts["data_lines_7003"] = sum("[data] Received" in ln for ln in t3.lines[n0:])
    facts["served_by"] = {t.name: sum("[find] Served" in ln for ln in t.lines) - served0[t.name] for t in (t1, t2)}
    shell("ls downloads")
    shell(f"sha256sum downloads/{cid}")
    facts["downloads"] = sorted(p.name for p in (DEMO / "downloads").iterdir()) if (DEMO / "downloads").exists() else []

    # 33:00-36:00 DEMO 3: FAILURE AND RESILIENCE
    t1.quit()
    shell('echo "Published after node 7001 went offline." > after.txt')
    n2, n3 = len(t2.lines), len(t3.lines)
    t2.type("put after.txt", 4.0)
    cid2 = next(ln.split(": ")[1] for ln in t2.lines[n2:] if ln.startswith("[publish] Stored locally"))
    facts["demo3_put_on_7002"] = {"content_id": cid2, "out_7002": t2.lines[n2:], "out_7003": t3.lines[n3:],
                                  "7003_has_it": (DEMO / "peer-data-7003" / cid2).exists()}
    t2.quit()
    missing = hashlib.sha256(b"content that no running peer has").hexdigest()
    n3 = len(t3.lines)
    t3.type(f"get {missing}", 8.0)
    facts["demo3_get_with_7001_7002_down"] = t3.lines[n3:]
    t3.quit()

    facts["final_dirs"] = listing()
    facts["literal_backslash_n_lines"] = [txt for _, _, txt in LOG if txt.startswith("\\n[data]")]
    (OUT / "transcript.txt").write_text("\n".join(f"{t:8.3f}  {who:<10} {txt}" for t, who, txt in LOG) + "\n")
    (OUT / "transcript.json").write_text(json.dumps(LOG, indent=1))
    (OUT / "facts.json").write_text(json.dumps(facts, indent=2))
    print(json.dumps(facts, indent=2))


if __name__ == "__main__":
    main()
