# AEON COMPUTE INFRASTRUCTURE (ACI) // C2 ORCHESTRATOR (ACI A9 PRO)

**Decentralized, Zero-Trust High-Throughput Edge Compute Grid**  
*Turning idle consumer smartphones and laptops into a fault-tolerant distributed supercomputer.*

## 1. Executive Summary
**Aeon Compute Infrastructure (ACI)** is a lightweight, high-throughput Command & Control (C2) orchestration engine written in pure Python. Designed to challenge the high costs and centralization of traditional cloud providers (AWS/GCP), ACI aggregates heterogeneous edge devices (Android smartphones running Python/Pydroid, laptops, and desktops) across a zero-trust **Tailscale Mesh VPN** into a unified parallel processing cluster.

### Verified Mark A9 Pro Benchmark Telemetry
* **Benchmark Workload:** `10,000,000` elements sliced into `500` distributed chunks (`20,000` elements/chunk).
* **Execution Velocity:** `42.28s – 47.36s` across heterogeneous mobile + desktop edge nodes (`10.6 – 11.8 chunks/sec`).
* **Network Bandwidth Saved:** **`68.7%`** real-time payload reduction via on-the-fly `zlib` stream compression.
* **Chaos Fault-Tolerance:** **100% completion (`500 / 500` chunks)** under active multi-node termination, hot-swapping, and full cluster drop/reconnect cycles.

## 2. Core Systems Architecture

1. **Iron Gate Zero-Trust Authentication & Dynamic C2 Config:**
   * All edge workers authenticate via a zlib-compressed cryptographic token handshake (`VSC-IRON-GATE`) before entering the standby pool.
   * Live C2 reconfiguration allows the operator to dynamically update **TCP Ports** (`3000`), **UDP Radar Ports** (`9999`), **Auth Tokens**, and **Max Packet Byte Limits** (`65,536 Bytes`) directly from the web dashboard without restarting the orchestrator.

2. **Bidirectional 4-Byte Big-Endian TCP Framing (`struct.pack('>I')`):**
   * Eliminates TCP stream concatenation ("sticky packets") and buffer truncation across high-latency wireless edge links.
   * Every outbound task payload and inbound telemetry report is prefixed with an exact 4-byte unsigned integer length header and validated against the C2 byte-control circuit breaker.

3. **RLock Thread-Safe Automated Fault-Rescue ("Kill-Switch" Recovery):**
   * Powered by a re-entrant state synchronization core (`threading.RLock()`), a `4.0s` socket execution watchdog, and an asynchronous UDP heartbeat radar (`Port 9999`).
   * If any mobile or desktop node disconnects mid-computation, the C2 engine immediately marks the endpoint `DEAD`, extracts the orphaned chunk from `active_tasks`, and re-queues it into `task_bag` for surviving or newly connected nodes—guaranteeing **zero data loss**.

## 3. Repository Structure
* `A9H_pro.py` — **Master C2 Orchestrator & Enterprise Web Telemetry Dashboard** (Flask + Multithreaded TCP/UDP Engine).
* `A9W_pro.py` — **Persistent Edge Worker Node** (Runs on Desktop Python or Android via Pydroid 3 / Termux).

## 4. Quick Start & Reproduction Guide

### Step 1: Start the Master C2 Orchestrator
```bash
pip install flask
python A9H_pro.py