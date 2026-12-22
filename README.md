# P2P-CASP — Chunk-Assisted Peer-to-Peer Map Distribution over UDP

![Python](https://img.shields.io/badge/Python-3.10.12-blue)
![Transport](https://img.shields.io/badge/Transport-Custom%20UDP-orange)
![Platform](https://img.shields.io/badge/Tested%20On-Ubuntu%20WSL2%206.18.58.1-success)
![Course](https://img.shields.io/badge/Course-CSE361%20Computer%20Networking-lightgrey)

**P2P-CASP** is a custom UDP-based hybrid peer-to-peer protocol for distributing a verified `64×64` map across a swarm of four peers under bandwidth limits, packet loss, asymmetric latency, and mid-transfer peer churn. A rate-limited authority server bootstraps peer discovery and chunk manifests, while peers offload bulk transfer by exchanging 32-byte chunk bitmaps, tracking neighbor RTTs, and fetching missing chunks directly from one another.

---

## System Architecture

```text
                       ┌───────────────────────────────────────┐
                       │         Authority Server (:5000)      │
                       │  • 50 kbps Token Bucket (6250 B/s)    │
                       │  • Priority Queues (Control > Data)   │
                       │  • Peer Registry & Chunk Manifest     │
                       └──────────────────┬────────────────────┘
                                          │ INIT / PEER_LIST / MANIFEST /
                                          │ Seed Chunks / ALL_COMPLETE
               ┌──────────────────────────┼──────────────────────────┐
               ▼                          ▼                          ▼
     ┌──────────────────┐       ┌──────────────────┐       ┌──────────────────┐
     │  Client 1 (:5001)│◀─────▶│  Client 2 (:5002)│◀─────▶│  Client 3 (:5003)│
     │  [Slow Lane in   │       │  [Slow Lane +    │       │  [Fast Lane]     │
     │   asym_delay]    │       │   Churn Target]  │       │                  │
     └────────┬─────────┘       └────────┬─────────┘       └────────┬─────────┘
              │                          │                          │
              └──────────────────────────┼──────────────────────────┘
                                         ▼
                               ┌──────────────────┐
                               │  Client 4 (:5004)│
                               │  [Fast Lane]     │
                               └──────────────────┘
       Peer-to-Peer Mesh: CHUNK_BITMAP (32B) • PEER_HEARTBEAT (EWMA RTT) • CHUNK_REQ/DATA
```

---

## Protocol & System Specifications

| Parameter | Specification |
| :--- | :--- |
| **Map Payload** | `64×64` `uint8` row-major grid (`4,096 bytes`), partitioned into `16×16` = **256 chunks** (`4×4` bytes each) |
| **Integrity Verification** | Per-chunk & full-map **BLAKE2s** (`16-byte` digest) |
| **Server Egress Cap** | Token bucket at `6,250 bytes/s` (`50 kbps`) with strict control-over-data queue priority |
| **Peer Availability Sync** | Compressed **32-byte binary chunk bitmaps** (`256 bits`) exchanged periodically between active peers |
| **RTT Estimation** | Probe-based **EWMA** ($\alpha = 0.125$, `0.5s` heartbeat interval, `1.0s` probe expiry) |
| **Default Ports** | Server: `UDP 5000` · Clients 1–4: `UDP 5001–5004` |

---

## Repository Structure

```text
P2P-CASP-Computer-Networking-Project/
├── protocol.py          # Binary header packing/unpacking, constants, flags, and message types
├── server.py            # Authority server, manifest fragmenter, 50 kbps token bucket, peer registry
├── client.py            # Peer logic: discovery, bitmaps, EWMA RTT, chunk exchange, CSV metrics export
├── tests.py             # Unit tests for protocol serialization and core helpers
├── run_experiments.sh   # Automated Linux tc/netem + tcpdump 20-trial experiment harness
├── .gitignore           # Excludes generated results/ artifacts and local caches
└── README.md            # Project documentation and reproduction guide
```

---

## Environment & Requirements

The automated test suite and network impairments are verified on Linux (Ubuntu via WSL2):

* **OS / Kernel:** Ubuntu on WSL2 (`6.18.58.1-microsoft-standard-WSL2`)
* **Python:** `Python 3.10.12` (standard library only—no external `pip` packages required for core protocol execution)
* **Linux Networking Tools:** `iproute2` (`tc` with `sch_netem`, `sch_prio`, and `cls_u32` kernel modules)
* **Packet Capture:** `tcpdump 4.99.1`

Install Linux dependencies on Ubuntu/WSL2 if missing:

```bash
sudo apt update && sudo apt install -y python3 iproute2 tcpdump
```

---

## Quick Start — Manual Local Run (Windows / macOS / Linux)

When launched manually without the Linux runner, `server.py` and `client.py` fall back to `P2P_SEED=42` and write CSV outputs to the current directory (`.`). Open five terminals in the project root:

```bash
# Terminal 1 — Authority Server
python3 server.py

# Terminals 2–5 — Peer Swarm
python3 client.py 1 5001
python3 client.py 2 5002
python3 client.py 3 5003
python3 client.py 4 5004
```

*(On Windows PowerShell, substitute `python` for `python3` if needed.)*

---

## Automated Linux Experiment Suite (`run_experiments.sh`)

`run_experiments.sh` executes a reproducible **20-trial benchmark** (`4 scenarios × 5 deterministic seeds`), managing `tc netem` setup/teardown, process lifecycles, timeout protection, and `tcpdump` captures automatically. An `EXIT` / `INT` / `TERM` cleanup trap resets `lo` back to `noqueue` and stops stray processes even if aborted mid-run.

### Scenario Matrix

| Scenario Key | Network / Fault Condition (`lo`) | Runs (Seeds) | `.pcap` Captures |
| :--- | :--- | :--- | :--- |
| **`baseline`** | Clean loopback (`<1 ms`, `0%` loss) | 5 (`101–105`) | Runs 1–2 (`2` files) |
| **`loss5`** | `5%` uniform random packet loss across all UDP traffic | 5 (`101–105`) | Runs 1–2 (`2` files) |
| **`asym_delay`** | `100 ms ± 20 ms` delay on Clients 1 & 2 (`UDP 5001–5002`); Clients 3 & 4 unaffected | 5 (`101–105`) | Runs 1–2 (`2` files) |
| **`churn`** | Clean loopback + abrupt `kill -9` on **Client 2** at ~50% completion | 5 (`101–105`) | Runs 1–2 (`2` files) |

### Running the Suite

```bash
# 1. Grant execute permission (one-time)
chmod +x run_experiments.sh

# 2. Dry-run mode — validates tc/netem rules, 20 folders, and 8 .pcap files without running Python peers
sudo ./run_experiments.sh --dry-run

# 3. Full production benchmark — runs server.py + 4 clients across all 20 trials
sudo ./run_experiments.sh
```

### Runner–Application Contract & Output Layout

The harness injects two environment variables into every trial so application CLI arguments stay unchanged:

* **`P2P_SEED`**: Fixed RNG seed (`101–105`) consumed by both `server.py` and `client.py`.
* **`P2P_RUN_DIR`**: Target output directory for that trial (`results/<scenario>_<YYYYMMDD_HHMMSS>_seed<seed>/`).

Each completed trial produces:

```text
results/<scenario>_<YYYYMMDD_HHMMSS>_seed<seed>/
├── server.log               # Server stdout/stderr trace
├── client_1.log ... 4.log   # Per-client stdout/stderr traces
├── client_1_metrics.csv     # Per-client CSV (isolated files prevent write race conditions)
├── ...
└── capture.pcap             # Present on Runs 1 & 2 of every scenario (8 .pcap files total)
```

**Metrics CSV Schema (`client_<id>_metrics.csv`):**

```csv
seed,client_id,completion_time_ms,completion_pct,p2p_transfer_ratio,duplicate_chunk_count,signaling_overhead,mean_rtt_per_peer,chunks_served
```

---

## Manual `tc` / `netem` Reference Commands (`lo`)

To apply or inspect impairments manually outside `run_experiments.sh`:

* **Moderate Loss (`5%` global):**
  ```bash
  sudo tc qdisc replace dev lo root netem loss 5%
  ```
* **Asymmetric Delay (`100 ms ± 20 ms` on UDP destination ports `5001` & `5002`):**
  ```bash
  sudo tc qdisc replace dev lo root handle 1: prio bands 4
  sudo tc qdisc add dev lo parent 1:4 handle 40: netem delay 100ms 20ms
  sudo tc filter add dev lo protocol ip parent 1:0 prio 1 u32 match ip protocol 17 0xff match ip dport 5001 0xffff flowid 1:4
  sudo tc filter add dev lo protocol ip parent 1:0 prio 1 u32 match ip protocol 17 0xff match ip dport 5002 0xffff flowid 1:4
  ```
* **Teardown & Verification (reset loopback to baseline):**
  ```bash
  sudo tc qdisc del dev lo root
  tc qdisc show dev lo   # Expected: qdisc noqueue 0: root refcnt 2
  ```

---

## Packet Capture & Wireshark Inspection

Captures are recorded on loopback with unbuffered writes (`-U`) and clean `SIGINT` flushing:

```bash
sudo tcpdump -U -Z root -i lo 'udp and portrange 5000-5004' -w capture.pcap
```

Open any generated `.pcap` in **Wireshark** and apply the display filter below to isolate protocol exchanges, retransmissions, and heartbeats:

```text
udp.port >= 5000 && udp.port <= 5004
```

---
