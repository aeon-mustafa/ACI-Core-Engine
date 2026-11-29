import socket
import json
import time
import threading
import queue
import zlib
import struct
import random
from datetime import datetime
from flask import Flask, request, jsonify, render_template_string

# ==========================================
# DYNAMIC C2 CONFIGURATION & IRON GATE
# ==========================================
HOST_IP = '0.0.0.0'
WEB_PORT = 5000

c2_config = {
    "tcp_port": 3000,
    "udp_port": 9999,
    "secret_token": "VSC-IRON-GATE",# must match the token configured on the server side for authentication
    "max_packet_bytes": 65536  # 64 KB Byte Control Limit
}

DNA_BASES = ['A', 'C', 'T', 'G']# DNA bases for sequence analysis

state_lock = threading.RLock()
task_bag = queue.Queue()
server_last_seen = {}          # {raw_ip: timestamp}
active_tasks = {}              # {full_ip: chunk_dict}
chunks_solved_scoreboard = {}  # {full_ip: count}
node_status = {}               # {full_ip: status_str}
event_logs = []                # Live C2 console feed

tcp_server_sock = None
udp_server_sock = None
# the Flask app for the embedded web dashboard

mission_state = {
    "status": "IDLE",
    "target_mutation": "GGTAC",
    "total_bases": 0,
    "chunk_size": 20000,
    "total_chunks": 0,
    "chunks_completed": 0,
    "total_mutations_found": 0,
    "start_time": 0.0,
    "elapsed_time": 0.0,
    "raw_bytes_sent": 0,
    "compressed_bytes_sent": 0
}

def log_event(tag, message):
    ts = datetime.now().strftime("%H:%M:%S")
    entry = f"[{ts}] [{tag}] {message}"
    print(entry)
    with state_lock:
        event_logs.insert(0, entry)
        if len(event_logs) > 60:
            event_logs.pop()

log_event("SYSTEM", "ACI C2 Orchestrator initialized. Iron Gate Zero-Trust active.")

# ==========================================
# EMBEDDED ENTERPRISE HTML DASHBOARD
# ==========================================
HTML_DASHBOARD = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <title>ACI | Aeon Compute Infrastructure</title>
    <style>
        * { box-sizing: border-box; font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; }
        body { background-color: #070a12; color: #e2e8f0; margin: 0; padding: 16px 22px; }
        .header { display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid #1e293b; padding-bottom: 10px; margin-bottom: 14px; }
        .header h1 { margin: 0; font-size: 20px; color: #38bdf8; letter-spacing: 1px; }
        .sub-brand { font-size: 11px; color: #94a3b8; letter-spacing: 2px; margin-top: 3px; }
        .badge { background: #0284c7; color: white; padding: 6px 14px; border-radius: 20px; font-size: 11px; font-weight: bold; letter-spacing: 0.8px; }
        .metrics { display: grid; grid-template-columns: repeat(6, 1fr); gap: 12px; margin-bottom: 16px; }
        .metric-box { background: #111827; padding: 12px; border-radius: 8px; text-align: center; border: 1px solid #1f2937; border-left: 4px solid #38bdf8; }
        .metric-box .val { font-size: 20px; font-weight: bold; color: #f8fafc; margin-top: 4px; }
        .metric-box .lbl { font-size: 10px; color: #94a3b8; text-transform: uppercase; letter-spacing: 1px; }
        .grid { display: grid; grid-template-columns: 380px 1fr; gap: 16px; }
        .card { background: #111827; border: 1px solid #1f2937; border-radius: 10px; padding: 16px; box-shadow: 0 4px 10px rgba(0,0,0,0.4); }
        .card h2 { margin-top: 0; font-size: 13px; color: #38bdf8; border-bottom: 1px solid #1f2937; padding-bottom: 8px; text-transform: uppercase; letter-spacing: 1px; }
        label { display: block; margin-top: 9px; font-size: 11px; color: #cbd5e1; }
        input[type="text"], input[type="number"], input[type="file"], select {
            width: 100%; padding: 7px 9px; margin-top: 4px; background: #1e293b; border: 1px solid #334155; color: white; border-radius: 6px; font-size: 12px;
        }
        .row-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
        .calc-preview { margin-top: 8px; padding: 7px; background: #0f172a; border: 1px dashed #334155; border-radius: 6px; font-size: 11px; color: #38bdf8; text-align: center; }
        .seed-row { display: flex; align-items: center; gap: 8px; margin-top: 10px; font-size: 11px; color: #94a3b8; }
        .btn-primary { width: 100%; margin-top: 12px; padding: 10px; background: #0ea5e9; color: white; border: none; border-radius: 6px; font-size: 12px; font-weight: bold; cursor: pointer; letter-spacing: 0.5px; }
        .btn-primary:hover { background: #0284c7; }
        .btn-config { width: 100%; margin-top: 10px; padding: 8px; background: #10b981; color: #052e16; border: none; border-radius: 6px; font-size: 11px; font-weight: bold; cursor: pointer; letter-spacing: 0.5px; }
        .btn-config:hover { background: #059669; color: white; }
        .btn-row { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; margin-top: 8px; }
        .btn-danger { padding: 8px; background: #dc2626; color: white; border: none; border-radius: 6px; font-size: 11px; font-weight: bold; cursor: pointer; }
        .btn-secondary { padding: 8px; background: #334155; color: white; border: none; border-radius: 6px; font-size: 11px; font-weight: bold; cursor: pointer; }
        .progress-container { width: 100%; background: #1e293b; height: 18px; border-radius: 10px; overflow: hidden; margin: 10px 0; position: relative; }
        .progress-bar { height: 100%; background: linear-gradient(90deg, #0ea5e9, #10b981); width: 0%; transition: width 0.2s; }
        table { width: 100%; border-collapse: collapse; margin-top: 8px; }
        th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid #1f2937; font-size: 12px; }
        th { color: #64748b; font-size: 10px; text-transform: uppercase; }
        .status-online { color: #10b981; font-weight: bold; }
        .status-dead { color: #ef4444; font-weight: bold; }
        .console-box { margin-top: 12px; background: #050811; border: 1px solid #1e293b; border-radius: 8px; padding: 10px; height: 210px; overflow-y: auto; font-family: Consolas, monospace; font-size: 11px; color: #38bdf8; }
        .console-line { margin-bottom: 4px; color: #94a3b8; }
        .console-line:first-child { color: #10b981; font-weight: bold; }
        .config-section { margin-top: 14px; padding-top: 12px; border-top: 1px solid #1f2937; }
    </style>
</head>
<body>
    <div class="header">
        <div>
            <h1>AEON COMPUTE INFRASTRUCTURE (ACI) // C2 ORCHESTRATOR</h1>
            <div class="sub-brand">DECENTRALIZED HIGH-THROUGHPUT COMPUTE GRID • RELEASE A9 PRO</div>
        </div>
        <span class="badge" id="top_badge">IRON GATE: TCP 3000 | UDP 9999</span>
    </div>

    <div class="metrics">
        <div class="metric-box"><div class="lbl">Cluster Status</div><div class="val" id="m_status">IDLE</div></div>
        <div class="metric-box"><div class="lbl">Pattern Matches</div><div class="val" id="m_mutations">0</div></div>
        <div class="metric-box"><div class="lbl">Execution Time</div><div class="val" id="m_time">0.00s</div></div>
        <div class="metric-box"><div class="lbl">Chunk Progress</div><div class="val" id="m_progress">0 / 0</div></div>
        <div class="metric-box"><div class="lbl">Live Velocity</div><div class="val" id="m_speed">0 /s</div></div>
        <div class="metric-box"><div class="lbl">Zlib Bandwidth Saved</div><div class="val" id="m_zlib">0%</div></div>
    </div>

    <div class="grid">
        <div class="card">
            <h2>Workload & Payload Orchestration</h2>

            <label>Select Compute Engine Module:</label>
            <select id="engine_module">
                <option value="biotech" selected>Module A: High-Throughput Sequence Analysis (Active)</option>
                <option value="render" disabled>Module B1: Distributed Ray-Trace Rendering (Pipeline)</option>
                <option value="ml" disabled>Module B2: Federated Matrix & ML Compute (Pipeline)</option>
            </select>

            <label>Target Search Vector / Motif Pattern:</label>
            <input type="text" id="target_motif" value="GGTAC">

            <label>Dataset Input Source:</label>
            <select id="source_type" onchange="toggleUpload()">
                <option value="synthetic">Synthesize Custom Benchmark Dataset (In-Memory)</option>
                <option value="upload">Upload Custom Dataset File (.txt / .fasta / .dat)</option>
            </select>

            <div id="synth_box">
                <div class="row-2">
                    <div>
                        <label>Total Elements / Bases:</label>
                        <input type="number" id="total_bases" value="10000000" min="1000" step="100000" oninput="updatePreview()">
                    </div>
                    <div>
                        <label>Chunk Size (Elements):</label>
                        <input type="number" id="chunk_size" value="20000" min="500" step="1000" oninput="updatePreview()">
                    </div>
                </div>
                <div class="calc-preview" id="chunk_preview">
                    Grid Allocation: 500 Distributed Chunks (20,000 elements/chunk)
                </div>
                <div class="seed-row">
                    <input type="checkbox" id="use_seed">
                    <span>Lock Deterministic Seed (Seed=42 for exact repeatable QA)</span>
                </div>
            </div>

            <div id="upload_box" style="display:none;">
                <label>Select Raw Dataset File:</label>
                <input type="file" id="dna_file" accept=".txt,.fasta,.dat">
                <label>Custom Chunk Size for File Slicing:</label>
                <input type="number" id="upload_chunk_size" value="20000" min="500">
            </div>

            <button class="btn-primary" onclick="launchMission()">DEPLOY WORKLOAD TO ACI GRID</button>
            <div class="btn-row">
                <button class="btn-danger" onclick="abortMission()">ABORT WORKLOAD</button>
                <button class="btn-secondary" onclick="exportReport()">EXPORT TELEMETRY</button>
            </div>

            <!-- NEW: C2 NETWORK, BYTE CONTROL & IRON GATE PANEL -->
            <div class="config-section">
                <h2>C2 Network, Byte Control & Iron Gate Config</h2>
                <div class="row-2">
                    <div>
                        <label>TCP Port:</label>
                        <input type="number" id="cfg_tcp_port" value="3000" min="1024" max="65535">
                    </div>
                    <div>
                        <label>UDP Radar Port:</label>
                        <input type="number" id="cfg_udp_port" value="9999" min="1024" max="65535">
                    </div>
                </div>
                <div class="row-2">
                    <div>
                        <label>Iron Gate Auth Token:</label>
                        <input type="text" id="cfg_token" value="VSC-IRON-GATE-2026">
                    </div>
                    <div>
                        <label>Max Packet Limit (Bytes):</label>
                        <input type="number" id="cfg_max_bytes" value="65536" min="1024" step="1024">
                    </div>
                </div>
                <button class="btn-config" onclick="applyConfig()">UPDATE C2 NETWORK & BYTE CONFIG</button>
            </div>
        </div>

        <div class="card">
            <h2>Live Edge Node Telemetry & Fault Radar</h2>
            <div class="progress-container">
                <div class="progress-bar" id="p_bar"></div>
            </div>
            <table>
                <thead>
                    <tr>
                        <th>Edge Node Endpoint</th>
                        <th>Iron Gate Auth</th>
                        <th>Node State</th>
                        <th>Chunks Processed</th>
                        <th>Grid Share</th>
                    </tr>
                </thead>
                <tbody id="node_table">
                    <tr><td colspan="5" style="text-align:center; color:#64748b;">Listening for authenticated ACI edge nodes...</td></tr>
                </tbody>
            </table>

            <h2 style="margin-top: 20px;">Live C2 Orchestration Event Stream</h2>
            <div class="console-box" id="c2_logs"></div>
        </div>
    </div>

    <script>
        let latestTelemetry = {};

        function updatePreview() {
            const total = parseInt(document.getElementById('total_bases').value) || 0;
            const csize = parseInt(document.getElementById('chunk_size').value) || 1;
            const chunks = Math.ceil(total / csize);
            document.getElementById('chunk_preview').innerText =
                `Grid Allocation: ${chunks.toLocaleString()} Distributed Chunks (${csize.toLocaleString()} elements/chunk)`;
        }

        function toggleUpload() {
            const type = document.getElementById('source_type').value;
            document.getElementById('synth_box').style.display = (type === 'synthetic') ? 'block' : 'none';
            document.getElementById('upload_box').style.display = (type === 'upload') ? 'block' : 'none';
        }

        async function applyConfig() {
            const payload = {
                tcp_port: parseInt(document.getElementById('cfg_tcp_port').value) || 3000,
                udp_port: parseInt(document.getElementById('cfg_udp_port').value) || 9999,
                secret_token: document.getElementById('cfg_token').value.trim(),
                max_packet_bytes: parseInt(document.getElementById('cfg_max_bytes').value) || 65536
            };
            const res = await fetch('/api/config', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload)
            });
            const data = await res.json();
            if (data.error) alert(data.error);
        }

        async function launchMission() {
            const motif = document.getElementById('target_motif').value.trim().toUpperCase();
            const type = document.getElementById('source_type').value;
            const formData = new FormData();
            formData.append('target_motif', motif);
            formData.append('source_type', type);

            if (type === 'synthetic') {
                formData.append('total_bases', document.getElementById('total_bases').value);
                formData.append('chunk_size', document.getElementById('chunk_size').value);
                formData.append('use_seed', document.getElementById('use_seed').checked ? '1' : '0');
            } else {
                const fileInput = document.getElementById('dna_file');
                if (!fileInput.files.length) { alert("Please select a dataset file first!"); return; }
                formData.append('file', fileInput.files[0]);
                formData.append('chunk_size', document.getElementById('upload_chunk_size').value);
            }

            const res = await fetch('/api/launch', { method: 'POST', body: formData });
            const data = await res.json();
            if (data.error) alert(data.error);
        }

        async function abortMission() {
            await fetch('/api/abort', { method: 'POST' });
        }

        function exportReport() {
            const blob = new Blob([JSON.stringify(latestTelemetry, null, 2)], { type: 'application/json' });
            const a = document.createElement('a');
            a.href = URL.createObjectURL(blob);
            a.download = `ACI_Benchmark_Report_${Date.now()}.json`;
            a.click();
        }

        async function pollStatus() {
            try {
                const res = await fetch('/api/status');
                const data = await res.json();
                latestTelemetry = data;

                const m = data.mission;
                const cfg = data.config;
                document.getElementById('top_badge').innerText =
                    `IRON GATE: TCP ${cfg.tcp_port} | UDP ${cfg.udp_port} | LIMIT ${cfg.max_packet_bytes} B`;

                document.getElementById('m_status').innerText = m.status;
                document.getElementById('m_mutations').innerText = m.total_mutations_found.toLocaleString();
                document.getElementById('m_time').innerText = m.elapsed_time.toFixed(2) + 's';
                document.getElementById('m_progress').innerText = `${m.chunks_completed} / ${m.total_chunks}`;

                let speed = 0;
                if (m.elapsed_time > 0) {
                    speed = (m.chunks_completed / m.elapsed_time).toFixed(1);
                }
                document.getElementById('m_speed').innerText = `${speed} chk/s`;

                let savedPct = 0;
                if (m.raw_bytes_sent > 0) {
                    savedPct = ((1 - (m.compressed_bytes_sent / m.raw_bytes_sent)) * 100).toFixed(1);
                }
                document.getElementById('m_zlib').innerText = `${savedPct}%`;

                let pct = m.total_chunks > 0 ? (m.chunks_completed / m.total_chunks) * 100 : 0;
                document.getElementById('p_bar').style.width = pct + '%';

                const tbody = document.getElementById('node_table');
                const nodes = Object.keys(data.nodes);
                if (nodes.length === 0) {
                    tbody.innerHTML = `<tr><td colspan="5" style="text-align:center; color:#64748b;">Listening for authenticated ACI edge nodes on TCP Port ${cfg.tcp_port}...</td></tr>`;
                } else {
                    tbody.innerHTML = '';
                    nodes.forEach(ip => {
                        const info = data.nodes[ip];
                        const cls = info.status === 'DEAD' ? 'status-dead' : 'status-online';
                        const share = m.chunks_completed > 0 ? ((info.solved / m.chunks_completed) * 100).toFixed(1) + '%' : '0%';
                        tbody.innerHTML += `<tr>
                            <td>${ip}</td>
                            <td>VERIFIED</td>
                            <td class="${cls}">${info.status}</td>
                            <td><b>${info.solved}</b> chunks</td>
                            <td>${share}</td>
                        </tr>`;
                    });
                }

                const logBox = document.getElementById('c2_logs');
                logBox.innerHTML = data.logs.map(l => `<div class="console-line">${l}</div>`).join('');
            } catch (e) {}
        }
        setInterval(pollStatus, 200);
    </script>
</body>
</html>
"""

# ==========================================
# CORE ACI DISTRIBUTED ENGINE (BACKGROUND)
# ==========================================
def recv_exact(sock, num_bytes):
    buf = b''
    while len(buf) < num_bytes:
        data = sock.recv(num_bytes - len(buf))
        if not data:
            return None
        buf += data
    return buf

def start_udp_radar(port):
    global udp_server_sock
    if udp_server_sock:
        try:
            udp_server_sock.close()
        except Exception:
            pass

    def _run():
        global udp_server_sock
        radar = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        radar.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        radar.bind((HOST_IP, port))
        radar.settimeout(1.0)
        udp_server_sock = radar
        while c2_config["udp_port"] == port:
            try:
                msg, addr = radar.recvfrom(1024)
                server_last_seen[addr[0]] = time.time()
            except Exception:
                pass

    threading.Thread(target=_run, daemon=True).start()

def health_monitor():
    while True:
        current_time = time.time()
        with state_lock:
            for full_ip, status in list(node_status.items()):
                if status == "DEAD":
                    continue
                raw_ip = full_ip.split(':')[0]
                last_ping = server_last_seen.get(raw_ip, current_time)
                if current_time - last_ping > 6.0:
                    node_status[full_ip] = "DEAD"
                    if full_ip in active_tasks:
                        rescued = active_tasks.pop(full_ip)
                        task_bag.put(rescued)
                        log_event("FAULT-RESCUE", f"Node {full_ip} timed out! Rescued Chunk #{rescued['chunk_id']} back to queue.")
                    else:
                        log_event("ALERT", f"Node {full_ip} lost heartbeat and marked DEAD.")
        time.sleep(1)

def handle_tcp_server(conn, full_ip):
    raw_ip = full_ip.split(':')[0]
    try:
        conn.settimeout(15.0)
        hdr = recv_exact(conn, 4)
        if not hdr:
            conn.close()
            return
        auth_len = struct.unpack('>I', hdr)[0]
        if auth_len > c2_config["max_packet_bytes"]:
            log_event("BYTE-LIMIT", f"Blocked oversized handshake ({auth_len} B) from {full_ip}.")
            conn.close()
            return

        auth_packet = recv_exact(conn, auth_len)
        if not auth_packet:
            conn.close()
            return

        auth_data = json.loads(zlib.decompress(auth_packet).decode('utf-8'))
        if auth_data.get("auth_token") != c2_config["secret_token"]:
            log_event("SECURITY-BLOCK", f"Rejected unauthorized token from {full_ip}.")
            conn.close()
            return

        with state_lock:
            chunks_solved_scoreboard[full_ip] = 0
            node_status[full_ip] = "ONLINE (STANDBY)"
            server_last_seen[raw_ip] = time.time()

        log_event("IRON-GATE", f"Edge Node {full_ip} authenticated and entered standby pool.")

        while True:
            try:
                current_chunk = task_bag.get(timeout=1.0)
            except queue.Empty:
                with state_lock:
                    if node_status.get(full_ip) != "DEAD":
                        node_status[full_ip] = "ONLINE (STANDBY)"
                continue

            raw_json = json.dumps(current_chunk).encode('utf-8')
            compressed_chunk = zlib.compress(raw_json)

            if len(compressed_chunk) > c2_config["max_packet_bytes"]:
                log_event("BYTE-CONTROL", f"Compressed packet ({len(compressed_chunk)} B) exceeds limit ({c2_config['max_packet_bytes']} B)! Re-queued.")
                task_bag.put(current_chunk)
                time.sleep(1)
                continue

            with state_lock:
                active_tasks[full_ip] = current_chunk
                node_status[full_ip] = "COMPUTING PAYLOAD"
                mission_state["raw_bytes_sent"] += len(raw_json)
                mission_state["compressed_bytes_sent"] += len(compressed_chunk)

            conn.settimeout(4.0)
            conn.sendall(struct.pack('>I', len(compressed_chunk)) + compressed_chunk)

            rep_hdr = recv_exact(conn, 4)
            if not rep_hdr:
                break
            rep_len = struct.unpack('>I', rep_hdr)[0]
            if rep_len > c2_config["max_packet_bytes"]:
                log_event("BYTE-LIMIT", f"Rejected oversized report ({rep_len} B) from {full_ip}.")
                break

            report = recv_exact(conn, rep_len)
            if not report:
                break

            result = json.loads(zlib.decompress(report).decode('utf-8'))
            with state_lock:
                server_last_seen[raw_ip] = time.time()
                mission_state["total_mutations_found"] += result["mutation_count"]
                mission_state["chunks_completed"] += 1
                chunks_solved_scoreboard[full_ip] += 1
                active_tasks.pop(full_ip, None)

                if mission_state["chunks_completed"] >= mission_state["total_chunks"] and mission_state["total_chunks"] > 0:
                    if mission_state["status"] == "RUNNING":
                        mission_state["status"] = "COMPLETED"
                        mission_state["elapsed_time"] = time.time() - mission_state["start_time"]
                        log_event("BENCHMARK-DONE", f"Workload finished in {mission_state['elapsed_time']:.2f}s! Matches: {mission_state['total_mutations_found']}.")

    except Exception as e:
        log_event("DISCONNECT", f"Node {full_ip} connection lost ({e}).")
    finally:
        with state_lock:
            node_status[full_ip] = "DEAD"
            if full_ip in active_tasks:
                rescued = active_tasks.pop(full_ip)
                task_bag.put(rescued)
                log_event("FAULT-RESCUE", f"Recovered Chunk #{rescued['chunk_id']} from disconnected node {full_ip}.")
        conn.close()

def start_tcp_listener(port):
    global tcp_server_sock
    if tcp_server_sock:
        try:
            tcp_server_sock.close()
        except Exception:
            pass

    def _run():
        global tcp_server_sock
        main_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        main_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        main_socket.bind((HOST_IP, port))
        main_socket.listen(25)
        tcp_server_sock = main_socket
        while c2_config["tcp_port"] == port:
            try:
                conn, addr = main_socket.accept()
                full_ip = f"{addr[0]}:{addr[1]}"
                threading.Thread(target=handle_tcp_server, args=(conn, full_ip), daemon=True).start()
            except Exception:
                break

    threading.Thread(target=_run, daemon=True).start()

# ==========================================
# FLASK API ROUTES
# ==========================================
app = Flask(__name__)

@app.route('/')
def index():
    return render_template_string(HTML_DASHBOARD)

@app.route('/api/status')
def api_status():
    with state_lock:
        if mission_state["status"] == "RUNNING":
            mission_state["elapsed_time"] = time.time() - mission_state["start_time"]
        nodes_payload = {
            ip: {"status": st, "solved": chunks_solved_scoreboard.get(ip, 0)}
            for ip, st in node_status.items()
        }
        return jsonify({
            "mission": mission_state,
            "config": c2_config,
            "nodes": nodes_payload,
            "logs": event_logs[:25]
        })

@app.route('/api/config', methods=['POST'])
def api_config():
    data = request.get_json() or {}
    new_tcp = int(data.get("tcp_port", c2_config["tcp_port"]))
    new_udp = int(data.get("udp_port", c2_config["udp_port"]))
    new_token = str(data.get("secret_token", c2_config["secret_token"])).strip()
    new_max_bytes = max(1024, int(data.get("max_packet_bytes", c2_config["max_packet_bytes"])))

    tcp_changed = (new_tcp != c2_config["tcp_port"])
    udp_changed = (new_udp != c2_config["udp_port"])

    with state_lock:
        c2_config["tcp_port"] = new_tcp
        c2_config["udp_port"] = new_udp
        c2_config["secret_token"] = new_token
        c2_config["max_packet_bytes"] = new_max_bytes

    if tcp_changed:
        start_tcp_listener(new_tcp)
    if udp_changed:
        start_udp_radar(new_udp)

    log_event("C2-CONFIG", f"Updated Config -> TCP:{new_tcp} | UDP:{new_udp} | MaxBytes:{new_max_bytes} B | Token:'{new_token}'")
    return jsonify({"ok": True})

@app.route('/api/abort', methods=['POST'])
def api_abort():
    with state_lock:
        while not task_bag.empty():
            task_bag.get()
        active_tasks.clear()
        if mission_state["status"] == "RUNNING":
            mission_state["status"] = "ABORTED"
    log_event("C2-COMMAND", "Operator manually aborted active grid workload.")
    return jsonify({"ok": True})

@app.route('/api/launch', methods=['POST'])
def api_launch():
    target_motif = request.form.get('target_motif', 'GGTAC').upper()
    source_type = request.form.get('source_type', 'synthetic')
    chunk_size = max(500, int(request.form.get('chunk_size', 20000)))
    use_seed = request.form.get('use_seed') == '1'

    if use_seed:
        random.seed(42)
    else:
        random.seed(None)

    with state_lock:
        while not task_bag.empty():
            task_bag.get()
        active_tasks.clear()
        for ip in chunks_solved_scoreboard:
            chunks_solved_scoreboard[ip] = 0

    chunks_list = []
    if source_type == 'upload':
        uploaded_file = request.files.get('file')
        if not uploaded_file:
            return jsonify({"error": "No file uploaded!"})
        raw_dna = uploaded_file.read().decode('utf-8', errors='ignore').upper()
        clean_dna = ''.join([c for c in raw_dna if c in DNA_BASES])
        if not clean_dna:
            return jsonify({"error": "No valid elements (A, C, T, G) found in file!"})
        for i in range(0, len(clean_dna), chunk_size):
            chunks_list.append(clean_dna[i:i+chunk_size])
        total_bases = len(clean_dna)
    else:
        total_bases = max(1000, int(request.form.get('total_bases', 10000000)))
        full_chunks = total_bases // chunk_size
        remainder = total_bases % chunk_size
        for _ in range(full_chunks):
            chunks_list.append(''.join(random.choices(DNA_BASES, k=chunk_size)))
        if remainder > 0:
            chunks_list.append(''.join(random.choices(DNA_BASES, k=remainder)))

    with state_lock:
        mission_state.update({
            "status": "RUNNING",
            "target_mutation": target_motif,
            "total_bases": total_bases,
            "chunk_size": chunk_size,
            "total_chunks": len(chunks_list),
            "chunks_completed": 0,
            "total_mutations_found": 0,
            "start_time": time.time(),
            "elapsed_time": 0.0,
            "raw_bytes_sent": 0,
            "compressed_bytes_sent": 0
        })
        for idx, seq in enumerate(chunks_list):
            task_bag.put({
                "chunk_id": idx,
                "dna_sequence": seq,
                "target_pattern": target_motif
            })

    log_event("DEPLOY", f"Dispatched {total_bases:,} elements ({len(chunks_list)} chunks of {chunk_size:,}) | Vector: '{target_motif}'")
    return jsonify({"ok": True})

if __name__ == '__main__':
    start_udp_radar(c2_config["udp_port"])
    start_tcp_listener(c2_config["tcp_port"])
    threading.Thread(target=health_monitor, daemon=True).start()
    print("\n=======================================================")
    print("ACI C2 ORCHESTRATOR PRO ONLINE -> http://127.0.0.1:5000")
    print("=======================================================\n")
    app.run(host='0.0.0.0', port=WEB_PORT, debug=False)