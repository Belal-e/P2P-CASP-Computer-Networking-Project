import socket
import json
import time
import hashlib
import struct

from protocol import (
    ALL_COMPLETE, create_packet, parse_packet,
    INIT, PEER_LIST, MANIFEST_REQ,
    CHUNK_REQ, CHUNK_DATA, MAP_COMPLETE, PEER_HEARTBEAT,
    ACK, RETRANSMIT, MANIFEST_DATA, MAX_PAYLOAD_SIZE
)

SERVER_HOST = "0.0.0.0"
SERVER_PORT = 5000
BUFFER_SIZE = 2048

WIDTH = HEIGHT = 64
CHUNK_GRID = 16  # 16 chunks across and down

map_data = bytearray(
    (x * 17 + y * 31) % 256
    for y in range(HEIGHT)
    for x in range(WIDTH)
)

def get_chunk(chunk_id):
    chunk_row, chunk_col = divmod(chunk_id, CHUNK_GRID)
    first_y = chunk_row * 4
    first_x = chunk_col * 4

    return b"".join(
        map_data[y * WIDTH + first_x : y * WIDTH + first_x + 4]
        for y in range(first_y, first_y + 4)
    )

map_sha256 = hashlib.sha256(map_data).hexdigest()

chunk_manifest = []
for chunk_id in range(CHUNK_GRID * CHUNK_GRID):
    chunk_row, chunk_col = divmod(chunk_id, CHUNK_GRID)

    chunk_manifest.append({
        "id": chunk_id,
        "x": chunk_col * 4,
        "y": chunk_row * 4,
        "sha256": hashlib.sha256(get_chunk(chunk_id)).hexdigest(),
    })

MANIFEST = {
    "format_version": 1,
    "map_id": "map-64x64-v1",
    "encoding": "uint8-row-major",
    "width": 64,
    "height": 64,
    "hash_algorithm": "sha256",
    "chunk_grid": {
        "columns": 16,
        "rows": 16,
        "chunk_width": 4,
        "chunk_height": 4
    },
    "map_sha256": map_sha256,
    "chunks": chunk_manifest
}

registered_peers = {}
last_seen = {}
completed_peers = set()
active_peers = set()
client_timeout = 10
server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
server_socket.settimeout(0.01)

def register_peer(peer_id, address):
    registered_peers[peer_id] = address
    active_peers.add(peer_id)
    last_seen[peer_id] = time.time()
    print(f"SERVER: Registered Peer ID {peer_id} with address {address}")

def get_peer_list(excluded_peer_id):
    return [
        {"peer_id": peer_id, "address": address}
        for peer_id, address in registered_peers.items()
        if peer_id != excluded_peer_id
    ]

def serve():
    server_socket.bind((SERVER_HOST, SERVER_PORT))
    print(f"SERVER: Listening on {SERVER_HOST}:{SERVER_PORT}")
    packet_queue = []
    capacity = rate = 6250
    tokens = capacity
    last_refill = time.monotonic()
    while True:
        # Refill tokens based on elapsed time since last refill
        now = time.monotonic()
        tokens = min(capacity, tokens + (now - last_refill) * rate)
        last_refill = now
        
        if len(packet_queue) > 0 and len (packet_queue[0][0]) <= tokens:
            response, address = packet_queue.pop(0)
            tokens -= len(response)
            server_socket.sendto(response, address)
            continue

        for peer_id in last_seen.keys():
            if (peer_id in active_peers) and (time.time() - last_seen[peer_id] > client_timeout):
                print(f"SERVER: Peer {peer_id} has been inactive for more than {client_timeout} seconds. Handling...")
                active_peers.discard(peer_id)

        try:
            packet, address = server_socket.recvfrom(BUFFER_SIZE)
        except socket.timeout:
            continue
        except OSError as error:
            if getattr(error, "winerror", None) == 10054:
                print(
                    "SERVER: Ignoring UDP reset from an unreachable peer: "
                    f"{error}"
                )
                continue
            raise

        try:
            message_type, sequence_num, peer_id, payload, flags, chunk_id, timestamp_ms = parse_packet(packet)
        except ValueError as error:
            print(f"SERVER: Ignoring invalid packet from {address}: {error}")
            continue

        if message_type == INIT:
            register_peer(peer_id, address)
            peers = get_peer_list(peer_id)
            response = create_packet(
                message_type=PEER_LIST,
                sequence_num=sequence_num,
                peer_id=0,
                flags=0x00,
                payload=json.dumps(peers).encode("utf-8")
            )
            server_socket.sendto(response, address)
            print(f"SERVER: Sent peer list to Peer {peer_id}")

        elif peer_id not in registered_peers:
            print(f"SERVER: Ignoring packet from unregistered Peer ID {peer_id} at {address}")
            continue

        # To be decided
        # elif message_type == PEER_LIST_REFRESH:
        #     peers = get_peer_list(peer_id)
        #     response = create_packet(
        #         message_type=PEER_LIST,
        #         sequence_num=sequence_num,
        #         peer_id=0,
        #         flags=0x00,
        #         payload=json.dumps(peers).encode("utf-8")
        #     )
        #     server_socket.sendto(response, address)
        #     print(f"SERVER: Sent peer list to Peer {peer_id}")

        elif message_type == MANIFEST_REQ:
            manifest_bytes = json.dumps(MANIFEST, separators=(",", ":")).encode("utf-8")
            part_size = MAX_PAYLOAD_SIZE - 4
            parts = [
                manifest_bytes[i : i + part_size]
                for i in range(0, len(manifest_bytes), part_size)]

            for index, part in enumerate(parts):
                payload = struct.pack("!HH", index, len(parts)) + part
                response = create_packet(
                    message_type=MANIFEST_DATA,
                    sequence_num=sequence_num,
                    peer_id=0,
                    flags=0x00,
                    payload=payload
                )
                server_socket.sendto(response, address)

        elif message_type == CHUNK_REQ:
            response = create_packet(
                message_type=CHUNK_DATA,
                sequence_num=sequence_num,
                peer_id=0,
                flags=0x00,
                payload=get_chunk(chunk_id),
                chunk_id=chunk_id
            )
            packet_queue.append((response, address))

        elif message_type == MAP_COMPLETE:
            if peer_id not in completed_peers:
                completed_peers.add(peer_id)
                print(f"SERVER: Peer {peer_id} has completed the map. Total completed: {len(completed_peers)}/{len(active_peers)}")
                # Send ACK to the peer
                response = create_packet(
                    message_type=MAP_COMPLETE,
                    sequence_num=sequence_num,
                    peer_id=0,
                    flags=ACK,
                    payload=b"",
                )
                server_socket.sendto(response, address)
                # If all active peers have completed the map, send ALL_COMPLETE to all clients
                if active_peers and active_peers.issubset(completed_peers):
                    print("SERVER: All clients have completed the map. Sending ALL_COMPLETE to all clients.")
                    for peer_id, address in registered_peers.items():
                        response = create_packet(
                            message_type=ALL_COMPLETE,
                            sequence_num=sequence_num,
                            peer_id=0,
                            flags=0x00,
                            payload=b"",
                        )
                        server_socket.sendto(response, address)

        elif message_type == PEER_HEARTBEAT:
            last_seen[peer_id] = time.time()
            print(f"SERVER: Received heartbeat from Peer {peer_id}")
        
        else: 
            print(f"SERVER: ERROR: Server received packet of type {message_type}.")

if __name__ == "__main__":
    serve()