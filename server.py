import errno
import socket
import json
import time
import hashlib
import struct
import zlib

#server side randomness
import os, random
random.seed(int(os.getenv("P2P_SEED", "42")))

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

DIGEST_SIZE = 16

chunk_manifest = []
for chunk_id in range(CHUNK_GRID * CHUNK_GRID):
    chunk_row, chunk_col = divmod(chunk_id, CHUNK_GRID)

    chunk_manifest.append({
        "id": chunk_id,
        "x": chunk_col * 4,
        "y": chunk_row * 4,
        "blake2s": hashlib.blake2s(get_chunk(chunk_id), digest_size=DIGEST_SIZE).hexdigest(),
    })

MANIFEST = {
    "format_version": 1,
    "map_id": "map-64x64-v1",
    "encoding": "uint8-row-major",
    "width": 64,
    "height": 64,
    "hash_algorithm": "blake2s",
    "digest_size": DIGEST_SIZE,
    "chunk_grid": {
        "columns": 16,
        "rows": 16,
        "chunk_width": 4,
        "chunk_height": 4
    },
    "map_digest": hashlib.blake2s(map_data, digest_size=DIGEST_SIZE).hexdigest(),
    "chunks": chunk_manifest
}

registered_peers = {}
last_seen = {}
completed_peers = set()
active_peers = set()
pending_acks = {}
acked_keys = set()
CLIENT_TIMEOUT = 5 #seconds
ACK_TIMEOUT = 0.5 #seconds
raw_manifest_bytes = json.dumps(MANIFEST, separators=(",", ":")).encode("utf-8")
manifest_bytes = zlib.compress(raw_manifest_bytes)
part_size = MAX_PAYLOAD_SIZE - 4
parts = [
    manifest_bytes[i : i + part_size]
    for i in range(0, len(manifest_bytes), part_size)
    ]

server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
server_socket.settimeout(0.01)

def register_peer(peer_id, address):
    was_registered = peer_id in registered_peers
    registered_peers[peer_id] = address
    mark_peer_active(peer_id)
    if not was_registered:
        print(f"SERVER: Registered Peer ID {peer_id} with address {address}")

def get_peer_list(excluded_peer_id):
    return [
        {"peer_id": peer_id, "address": address}
        for peer_id, address in ((peer_id, registered_peers[peer_id]) for peer_id in active_peers) 
        if peer_id != excluded_peer_id
    ]

def mark_peer_active(peer_id):
    last_seen[peer_id] = time.monotonic()
    if peer_id not in active_peers:
        active_peers.add(peer_id)
        print(f"SERVER: Peer {peer_id} is active again.")

if __name__ == "__main__":
    server_socket.bind((SERVER_HOST, SERVER_PORT))
    print(f"SERVER: Listening on {SERVER_HOST}:{SERVER_PORT}")
    control_packet_queue = []
    chunk_packet_queue = []
    manifest_packet_queue = []
    chunk_bytes_since_manifest = 0
    capacity = rate = 6250
    tokens = capacity
    last_refill = time.monotonic()

    def queue_data_packet(response, address, ack_key, is_retry):
        packet_queue = (
            manifest_packet_queue
            if ack_key[2] == MANIFEST_DATA
            else chunk_packet_queue
        )
        packet_queue.append((response, address, ack_key, is_retry))

    while True:
        #Refill tokens based on elapsed time since last refill
        now = time.monotonic()
        tokens = min(capacity, tokens + (now - last_refill) * rate)
        last_refill = now

        #Check timed out ACKS
        for ack_key, state in list(pending_acks.items()):
            sent_at = state['sent_at']
            if sent_at is None or now - sent_at < ACK_TIMEOUT:
                continue

            peer_id, seq_num, msg_type, index = ack_key
            if msg_type == CHUNK_DATA:
                del pending_acks[ack_key]
                continue
            if not state['retransmitted']:
                if msg_type == CHUNK_DATA:
                    response = create_packet(
                        message_type=CHUNK_DATA,
                        sequence_num=seq_num,
                        peer_id=0,
                        flags=RETRANSMIT,
                        payload=get_chunk(index),
                        chunk_id=index
                    )
                elif msg_type == MANIFEST_DATA:
                    payload = struct.pack("!HH", index, len(parts)) + parts[index]
                    response = create_packet(
                        message_type=MANIFEST_DATA,
                        sequence_num=seq_num,
                        peer_id=0,
                        flags=RETRANSMIT,
                        payload=payload,
                    )
                #Reset the time to None so this can be ignored until the scheduler sets its time again
                state['sent_at'] = None
                queue_data_packet(response, state['address'], ack_key, True)

            else:
                del pending_acks[ack_key]

        # Control packet queue (PEER_LIST, ALL_COMPLETE)
        if len(control_packet_queue) > 0 and len(control_packet_queue[0][0]) <= tokens:
            response, address = control_packet_queue.pop(0)
            server_socket.sendto(response, address)
            tokens -= len(response)

        # Manifest and Chunk queue with priority for chunks
        has_chunks = bool(chunk_packet_queue)
        has_manifest = bool(manifest_packet_queue)
        if has_chunks and has_manifest:
            manifest_size = len(manifest_packet_queue[0][0])
            preferred_type = (
                MANIFEST_DATA
                if chunk_bytes_since_manifest >= 3 * manifest_size
                else CHUNK_DATA
            )
        elif has_chunks:
            preferred_type = CHUNK_DATA
        elif has_manifest:
            preferred_type = MANIFEST_DATA
        else:
            preferred_type = None

        if preferred_type is not None:
            other_type = (
                MANIFEST_DATA if preferred_type == CHUNK_DATA else CHUNK_DATA
            )
            for message_type in (preferred_type, other_type):
                packet_queue = (
                    manifest_packet_queue
                    if message_type == MANIFEST_DATA
                    else chunk_packet_queue
                )
                while packet_queue and packet_queue[0][2] not in pending_acks:
                    packet_queue.pop(0)

                if packet_queue and len(packet_queue[0][0]) <= tokens:
                    response, address, ack_key, is_retry = packet_queue.pop(0)
                    server_socket.sendto(response, address)
                    tokens -= len(response)
                    peer_id, _, _, index = ack_key
                    retry_note = " (retransmission)" if is_retry else ""
                    if message_type == MANIFEST_DATA:
                        print(
                            f"SERVER: Sent manifest part {index + 1}/{len(parts)} "
                            f"to Peer {peer_id}{retry_note}."
                        )
                    else:
                        print(
                            f"SERVER: Sent chunk {index} to Peer {peer_id}"
                            f"{retry_note}."
                        )
                    state = pending_acks[ack_key]
                    state['sent_at'] = time.monotonic()
                    if is_retry:
                        state['retransmitted'] = True

                    if message_type == MANIFEST_DATA:
                        chunk_bytes_since_manifest = 0
                    else:
                        chunk_bytes_since_manifest += len(response)
                    break

        #Track live peers
        for peer_id in last_seen.keys():
            elapsed = time.monotonic() - last_seen[peer_id]
            if (peer_id in active_peers) and (elapsed > CLIENT_TIMEOUT):
                print(f"SERVER: Peer {peer_id} has been inactive for more than {CLIENT_TIMEOUT} seconds. Handling...")
                active_peers.discard(peer_id)

        try:
            packet, address = server_socket.recvfrom(BUFFER_SIZE)
        except socket.timeout:
            continue
        except OSError as error:
            if (getattr(error, "winerror", None) == 10054 or error.errno == errno.ECONNREFUSED):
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

        #INIT HANDLING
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
            control_packet_queue.append((response, address))

        elif peer_id not in registered_peers:
            print(f"SERVER: Ignoring packet from unregistered Peer ID {peer_id} at {address}")
            continue

        #MANIFEST HANDLING
        elif message_type == MANIFEST_REQ:
            mark_peer_active(peer_id)
            if flags != ACK:
                for index, part in enumerate(parts):
                    payload = struct.pack("!HH", index, len(parts)) + part
                    response = create_packet(
                        message_type=MANIFEST_DATA,
                        sequence_num=sequence_num,
                        peer_id=0,
                        flags=0x00,
                        payload=payload
                    )
                    ack_key = (peer_id, sequence_num, MANIFEST_DATA, index)
                    if ack_key in pending_acks or ack_key in acked_keys:
                        continue
                    pending_acks[ack_key] = {'sent_at': None, 'address': address, 'retransmitted': False}
                    queue_data_packet(response, address, ack_key, False)
                
        elif message_type == MANIFEST_DATA and flags == ACK:
            mark_peer_active(peer_id)
            try:
                index_text = payload.decode("utf-8")
                index = int(index_text)
            except (ValueError, UnicodeDecodeError):
                print("SERVER: Malformed payload for MANIFEST_DATA ACK.")
                continue
            if index in range(0, len(parts)):
                ack_key = (peer_id, sequence_num, MANIFEST_DATA, index)
                if ack_key in pending_acks:
                    del pending_acks[ack_key]
                    acked_keys.add(ack_key)
                    print(f"SERVER: Received Ack for part {index + 1}/{len(parts)} of manifest from Peer {peer_id}.")
                else:
                    print(f"SERVER: Received unexpected MANIFEST DATA ACK from Peer {peer_id} with sequence number {sequence_num}")
            else:
                print("SERVER: Malformed payload for MANIFEST_DATA ACK: Index out of range.")


        #CHUNK HANDLING
        elif message_type == CHUNK_REQ:
            mark_peer_active(peer_id)
            response = create_packet(
                message_type=CHUNK_DATA,
                sequence_num=sequence_num,
                peer_id=0,
                flags=0x00,
                payload=get_chunk(chunk_id),
                chunk_id=chunk_id
            )
            ack_key = (peer_id, sequence_num, CHUNK_DATA, chunk_id)
            if ack_key in pending_acks or ack_key in acked_keys:
                continue
            pending_acks[ack_key] = {'sent_at': None, 'address': address, 'retransmitted': False}
            queue_data_packet(response, address, ack_key, False)

        elif message_type == CHUNK_DATA and flags == ACK:
            last_seen[peer_id] = time.monotonic()
            ack_key = (peer_id, sequence_num, CHUNK_DATA, chunk_id)
            if ack_key in pending_acks:
                del pending_acks[ack_key]
                acked_keys.add(ack_key)
                print(f"SERVER: Received Ack for chunk {chunk_id} of manifest from Peer {peer_id}.")
            else :
                print(f"SERVER: Received unexpected CHUNK DATA ACK from Peer {peer_id} with sequence number {sequence_num}")

        #MAP_COMPLETE HANDLING
        elif message_type == MAP_COMPLETE:
            mark_peer_active(peer_id)
            completed_peers.add(peer_id)
            print(f"SERVER: Peer {peer_id} has completed the map.")
            # Send ACK to the peer
            response = create_packet(
                message_type=MAP_COMPLETE,
                sequence_num=sequence_num,
                peer_id=0,
                flags=ACK,
                payload=b"",
            )
            control_packet_queue.append((response, address))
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
                    control_packet_queue.append((response, address))

        #HEARTBEAT HANDLING
        elif message_type == PEER_HEARTBEAT:
            mark_peer_active(peer_id)
            print(f"SERVER: Received heartbeat from Peer {peer_id}")
        
        else: 
            print(f"SERVER: ERROR: Server received packet of type {message_type} with flag {flags} from Peer {peer_id}.")