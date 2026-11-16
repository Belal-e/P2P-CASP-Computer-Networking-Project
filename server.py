import socket
import json
import time

from protocol import (
    create_packet, parse_packet,
    INIT, PEER_LIST, PEER_HEARTBEAT,
    CHUNK_BITMAP, CHUNK_REQ, CHUNK_DATA, MAP_COMPLETE,
    ACK, RETRANSMIT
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

registered_peers = {}
server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

def register_peer(peer_id, address):
    registered_peers[peer_id] = address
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

    while True:
        packet, address = server_socket.recvfrom(BUFFER_SIZE)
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
                peer_id=peer_id,
                flags=ACK,
                timestamp_ms=time.time()*(10**3),
                payload=json.dumps(peers).encode("utf-8")
            )
            server_socket.sendto(response, address)
            print(f"SERVER: Sent peer list to Peer ID {peer_id}")
        
        elif message_type == CHUNK_REQ:
            response = create_packet(
                message_type=CHUNK_DATA,
                sequence_num=sequence_num,
                peer_id=peer_id,
                flags=ACK,
                timestamp_ms=time.time()*(10**3),
                payload=get_chunk(chunk_id)
            )
            server_socket.sendto(response, address)
            print(f"SERVER: Acknowledged DATA from Peer ID {peer_id}")

if __name__ == "__main__":
    serve()