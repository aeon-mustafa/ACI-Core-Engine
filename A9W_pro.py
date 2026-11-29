import socket
import json
import time
import threading
import zlib
import struct

HOST_IP_ADDRESS = 'X.X.X.X'# if you use pan enter ther host ip  and if you use wan enter host's tailscale ip
TCP_PORT = 3000
UDP_PORT = 9999
SECRET_AUTH_TOKEN = "VSC-IRON-GATE"# secret token is used to authenticate the node with the C2 server. It should match the token configured on the server side.

keep_pinging = True

def heartbeat_engine():
    gun = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    while keep_pinging:
        try:
            gun.sendto(b"PONG", (HOST_IP_ADDRESS, UDP_PORT))
        except:
            pass
        time.sleep(2)

def recv_exact(sock, num_bytes):
    buf = b''
    while len(buf) < num_bytes:
        data = sock.recv(num_bytes - len(buf))
        if not data:
            return None
        buf += data
    return buf

def start_server_node():
    global keep_pinging
    print(" ACI PERSISTENT EDGE NODE ONLINE")
    threading.Thread(target=heartbeat_engine, daemon=True).start()

    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        client.connect((HOST_IP_ADDRESS, TCP_PORT))

        auth_payload = zlib.compress(json.dumps({"auth_token": SECRET_AUTH_TOKEN}).encode('utf-8'))
        client.sendall(struct.pack('>I', len(auth_payload)) + auth_payload)
        print(f"[VERIFIED] Connected to ACI C2 at {HOST_IP_ADDRESS}!")

        chunks_solved = 0
        while True:
            header = recv_exact(client, 4)
            if not header:
                break
            msg_len = struct.unpack('>I', header)[0]

            compressed_data = recv_exact(client, msg_len)
            if not compressed_data:
                break

            chunk = json.loads(zlib.decompress(compressed_data).decode('utf-8'))

            dna = chunk['dna_sequence']
            target = chunk['target_pattern']
            mutation_count = dna.count(target)

            # Realism & Pacing so local node doesn't starve remote phone node
            time.sleep(0.08)

            report = zlib.compress(json.dumps({"mutation_count": mutation_count}).encode('utf-8'))
            client.sendall(struct.pack('>I', len(report)) + report)

            chunks_solved += 1
            if chunks_solved % 25 == 0:
                print(f"[ACTIVE] Processed {chunks_solved} chunks...")

    except Exception as e:
        print(f"[DISCONNECTED] Connection closed: {e}")
    finally:
        keep_pinging = False
        client.close()

if __name__ == "__main__":
    start_server_node()