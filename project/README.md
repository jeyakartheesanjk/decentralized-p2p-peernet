# JK PeerNet — a peer-to-peer content network in Python (educational POC)

Code and results for the Code with JK video *I Built a Decentralized Internet Without a Central Server*.

> **Educational proof of concept. Run it on localhost or your own LAN only. Do not expose it to the Internet.**
> It is not a new Internet, not anonymous and not censorship-proof: it is a peer-to-peer application layer on top
> of ordinary IP networking. V2 adds a shared network key, but still has no encryption and no per-peer identity.

| path | what |
|---|---|
| `jk-peernet/peernet.py` | the script's code, verbatim (344 lines, standard library only) |
| `jk-peernet-v2/peernet_v2.py` | my V2: the problems the tests found, fixed (its docstring lists each change and why) |
| `harness/terminals.py` | runs the script's three-terminal demo as real processes and records every line |
| `harness/experiments.py` | many nodes in one process on 127.0.0.1, every message counted: echo, duplicates, tampering, an outsider, scale |
| `harness/dfs_diag.py` | traces one missed search hop by hop (why V1's flood runs depth-first) |
| `harness/v2_gossip_diag.py` | why V2 still misses: random fan-out of 4 vs forwarding to every peer |
| `sim/sim_dht.py` | simulation only (no sockets, needs numpy): flooding vs a Kademlia-style lookup, 50 to 5,000 nodes |
| `run_all.sh` | reproduces everything in `../results` |

## Run the demo (three terminals)

```sh
cd jk-peernet
python3 peernet.py --port 7001
python3 peernet.py --port 7002 --bootstrap 127.0.0.1:7001
python3 peernet.py --port 7003 --bootstrap 127.0.0.1:7002
# then: peers · put hello.txt · get <sha256> · quit
```

V2 is the same with `python3 peernet_v2.py` (optional `--network-key`, or `JK_PEERNET_KEY`; the built-in demo key is
public, so it only keeps out processes that don't know it).

## What the tests found (Python 3.14.0, macOS 27.3, Apple M1 Pro, December 16, 2026)

The script's code (V1):
- Peer tables are one-way: after joining, node 7001 knew only 7002, never 7003.
- The publisher gets its own STORE back: 4 STORE messages for one put on 3 nodes.
- `get` printed the result twice (both peers had the file), before "Searching", with a literal `\n` (the f-string
  has a doubled backslash).
- SHA-256 works: a corrupted replica is never served; with one bad copy of two the asker still gets the original.
- An outsider's DATA with wrong bytes is rejected, but unrequested DATA with a correct hash is written to
  `downloads/`; 8 × 900 kB STORE messages wrote 7.2 MB to every node; a fake sender was added as a peer.
- With all other peers down, `get` waits forever (no timeout, no message).
- At 50 nodes a search found the file in 7/30 cases; 17 of the 23 misses were within the TTL's
  reach (TTL 4 reaches 5 hops). Cause: `send_to_peers` is synchronous, so the flood runs depth-first and the short
  path's copy arrives last and is dropped as "seen" (`results/exp/dfs_diag.json`).

Scale test (a file on one node, 10 other nodes ask in turn, 3 random networks per size, seeds 42/43/44):

| nodes | V1 found | V1 FIND msgs/search | V2 found | V2 FIND msgs/search |
|---|---|---|---|---|
| 5 | 12/12 | 12 | 12/12 | 13 |
| 10 | 27/27 | 30 | 27/27 | 42 |
| 20 | 30/30 | 48 | 30/30 | 90 |
| 50 | 7/30 | 123 | 26/30 | 204 |

V2, all measured:
- First V2 (`experiments_v2a.json`): forwarding to every peer of dense two-way tables sent
  2,136 FIND messages per search at 50 nodes, and socketserver's default listen queue of 5 refused
  connections (5,798 "Could not contact" lines).
- Second V2 (`experiments_v2b.json`): the 16-peer cap left a late joiner in nobody's table (0/10 on one network).
  Fixed: a node that says HELLO directly always gets a place.
- Final V2: 26/30 at 50 nodes; a rerun gave 22/30. In every miss the FIND never reached the owner
  (random fan-out of 4). Forwarding to every peer found 30/30 at about 864 messages per search.

Simulation (routing only: no sockets, failures or attackers; `results/exp/sim_dht.json`):

| nodes | flood TTL 4 found | flood messages | Kademlia (k=8, alpha=3) found | queries |
|---|---|---|---|---|
| 50 | 38/40 | 282 | 40/40 | 8.1 |
| 200 | 36/40 | 977 | 40/40 | 9.7 |
| 1,000 | 18/40 | 3,036 | 40/40 | 10.9 |
| 5,000 | 7/40 | 7,420 | 40/40 | 12.3 |

## Limits that remain (V1 and V2)
Plain TCP (no encryption) · no per-peer identity · a direct callback for DATA (breaks behind NAT and firewalls) ·
whole files inside one JSON message (1 MB limit) · in-memory peer tables · flooding, not a DHT.
JK PeerNet is not an IPFS or libp2p implementation and is not compatible with either.
