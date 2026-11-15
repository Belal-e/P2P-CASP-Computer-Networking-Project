import socket
import json

from protocol import (
    create_packet,
    parse_packet,
    INIT, INIT_ACK,
    DATA, DATA_ACK
)

SERVER_HOST = "0.0.0.0"
SERVER_PORT = 5000
BUFFER_SIZE = 2048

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
            message_type, sequence_num, peer_id, _ = parse_packet(packet)
        except ValueError as error:
            print(f"SERVER: Ignoring invalid packet from {address}: {error}")
            continue

        if message_type == INIT:
            register_peer(peer_id, address)
            peers = get_peer_list(peer_id)
            response = create_packet(
                message_type=INIT_ACK,
                sequence_num=sequence_num,
                peer_id=peer_id,
                payload=json.dumps(peers).encode("utf-8")
            )
            server_socket.sendto(response, address)
            print(f"SERVER: Sent peer list to Peer ID {peer_id}")
        
        elif message_type == DATA:
            response = create_packet(
                message_type=DATA_ACK,
                sequence_num=sequence_num,
                peer_id=peer_id,
                payload=b"Data received"
            )
            server_socket.sendto(response, address)
            print(f"SERVER: Acknowledged DATA from Peer ID {peer_id}")

if __name__ == "__main__":
    serve()