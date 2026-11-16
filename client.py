import socket
import json
import sys
import struct
import hashlib
import time
from pathlib import Path

from protocol import (
    create_packet,
    parse_packet,
    INIT,
    PEER_LIST,
    PEER_HEARTBEAT,
    CHUNK_BITMAP, 
    CHUNK_REQ,
    CHUNK_DATA,
    MAX_PAYLOAD_SIZE,
    MANIFEST_REQ,
    MANIFEST_DATA,
    MAP_COMPLETE,
    ACK,
    RETRANSMIT
)


# Server Configuration
SERVER_IP = "127.0.0.1"
SERVER_PORT = 5000

SERVER_ADDRESS = (SERVER_IP, SERVER_PORT)

# Client Configuration
try:
    MY_PEER_ID = int(sys.argv[1])
except IndexError:
    MY_PEER_ID = 1

try:
    MY_PORT = int(sys.argv[2])
except IndexError:
    MY_PORT = 5001

# Constants
EXPECTED_PEERS = 4   # Number of clients in the system
BUFFER_SIZE = 2048   #

HEARTBEAT_INTERVAL = 3  # Send heartbeat to peers every 3 seconds
PEER_TIMEOUT = 10 # Consider a peer as inactive if no heartbeat received for 10 seconds

BITMAP_INTERVAL = 2  # Advertise locally available chunks every 2 seconds using CHUNK_BITMAP
PEER_REFRESH_INTERVAL = 2  # Contact the server every 2 seconds to refresh the peer list using INIT
COMPLETE_INTERVAL = 2 # Announce MAP_COMPLETE every 2 seconds after finishing the map.

REQUEST_TIMEOUT = 3  # If a requested chunk doesn't arrive within 3 seconds, consider that request timed out.
MAX_PENDING_REQUESTS = 8 # Allow at most 8 outstanding chunk requests simultaneously.

CHUNK_DIRECTORY = Path(__file__).parent
PEER_CHUNK_DIRECTORY = CHUNK_DIRECTORY / f"peer_{MY_PEER_ID}"

MANIFEST = None
MANIFEST_PARTS = {}

PEERS = {}  # Stores information about other clients (peers) received from the server. {peer id: peer address}
LOCAL_CHUNKS = {} # Stores information about chunks that this client has available to share with other peers. {chunk id: chunk data in bytes} 
RECEIVED_CHUNKS = set() # Keeps track of chunks successfully received by the client {chunk id, chunk id}

MAP_DATA = None # Stores complete map as byte array

pending_requests = {} # Keeps track of chunk requests that have been sent but haven't received their responses yet. {sequence number: {chunk id: , peer id: , address:  }} 

PEER_BITMAPS = {} # Tracks which chunks each peer owns {peer id: set of available chunk ids}

FAILED_PEERS = {} # Prevents repeatedly requesting a failed chunk from the same peer. {chunk id: set of peers that failed} 

COMPLETED_PEERS = set() # Tracks peers that finished downloading.   {Peers that completed the map}

LAST_SEEN = {} # Stores the last time we received a heartbeat from each peer. 
INACTIVE_PEERS = set() # Stores peers that haven't sent a heartbeat within PEER_TIMEOUT.
pending_init_sequences = {} # Stores sequence numbers of INIT messages sent to the server when refreshing the peer list.

# Sequence number
sequence_num = 0

def get_sequence_num():
    global sequence_num
    sequence_num += 1
    return sequence_num


# UDP socket
client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
client.bind(("0.0.0.0", MY_PORT))
client.settimeout(5)


# Receive Packet
def receive_packet():
    packet, address = client.recvfrom(BUFFER_SIZE)

    (
        message_type,
        received_sequence,
        peer_id,
        payload,
        flags,
        chunk_id,
        timestamp_ms
    ) = parse_packet(packet)
    
    return (
        message_type,
        received_sequence,
        peer_id,
        payload,
        flags,
        chunk_id,
        timestamp_ms,
        address
        )


# Send Packet
def send_packet(message_type, address, sequence, payload=b"", chunk_id=0):
    packet = create_packet(
            message_type=message_type,
            sequence_num=sequence,
            peer_id=MY_PEER_ID,
            payload=payload,
            chunk_id=chunk_id
        )
    
    client.sendto(packet, address)


# Send init
def send_init():

    print(f"CLIENT {MY_PEER_ID}: Sending INIT...")

    sequence = get_sequence_num()

    # Register the sequence before sending the packet.
    pending_init_sequences[sequence] = time.time()

    send_packet(
        message_type=INIT,
        address=SERVER_ADDRESS,
        sequence=sequence,
        payload=b"Hello Server"
    )

    try:
        while True:

            (
                message_type,
                received_sequence,
                peer_id,
                payload,
                flags,
                chunk_id,
                timestamp_ms,
                address
            ) = receive_packet()

            # Ignore packets that are not the response to this INIT.
            if address != SERVER_ADDRESS:
                continue

            if message_type != PEER_LIST:
                continue

            if received_sequence != sequence:
                continue

            # We received the matching response.
            del pending_init_sequences[sequence]

            update_peer_list(payload)

            print(
                f"CLIENT {MY_PEER_ID}: "
                f"Initialization completed"
            )

            return

    except socket.timeout:
        pending_init_sequences.pop(sequence, None)

        print(
            f"CLIENT {MY_PEER_ID}: "
            f"INIT request timed out"
        )

        raise

# Peer Management
def update_peer_list(payload):
    global PEERS

    received_peers = json.loads(payload.decode("utf-8"))

    old_peers = PEERS.copy()
    PEERS.clear()

    # Add all received peers.
    for peer in received_peers:
        peer_id = int(peer["peer_id"])
        address = tuple(peer["address"])

        PEERS[peer_id] = address

        # Initialize last-seen time for new peers.
        if peer_id not in LAST_SEEN:
            LAST_SEEN[peer_id] = time.time()

    # Remove information about peers no longer listed.
    for peer_id in list(PEER_BITMAPS):
        if peer_id not in PEERS:
            del PEER_BITMAPS[peer_id]

    for peer_id in list(LAST_SEEN):
        if peer_id not in PEERS:
            del LAST_SEEN[peer_id]
            INACTIVE_PEERS.discard(peer_id)

    # Display the updated peer list.
    print(f"CLIENT {MY_PEER_ID}: Peer list updated")

    for peer_id, address in PEERS.items():
        print(f"    Peer {peer_id}: {address}")

    # Advertise our chunks if the peer list changed.
    if old_peers != PEERS and LOCAL_CHUNKS:
        send_peer_bitmap()

def refresh_peer_list():

    sequence = get_sequence_num()

    # Register before sending so the response can be recognized.
    pending_init_sequences[sequence] = time.time()

    try:
        send_packet(
            message_type=INIT,
            address=SERVER_ADDRESS,
            sequence=sequence,
            payload=b"Hello Server"
        )

    except OSError:
        pending_init_sequences.pop(sequence, None)
        raise

# Chunk Bitmap
def create_bitmap():

    total_chunks = len(MANIFEST["chunks"])
    bitmap = bytearray((total_chunks + 7) // 8)

    for chunk_id in LOCAL_CHUNKS:
        byte_index = chunk_id // 8
        bit_index = chunk_id % 8    
        bitmap[byte_index] |= 1 << bit_index
    return bytes(bitmap)


def update_peer_bitmap(peer_id, payload):

    total_chunks = len(MANIFEST["chunks"])
    expected_size = (total_chunks + 7) // 8

    if len(payload) != expected_size:
        print(f"CLIENT {MY_PEER_ID}: Invalid bitmap from Peer {peer_id}")
        return

    available_chunks = set()

    for chunk_id in range(total_chunks):

        byte_index = chunk_id // 8
        bit_index = chunk_id % 8

        if payload[byte_index] & (1 << bit_index):
            available_chunks.add(chunk_id)

    PEER_BITMAPS[peer_id] = available_chunks

    print(
        f"CLIENT {MY_PEER_ID}: "
        f"Peer {peer_id} has {len(available_chunks)} chunks"
    )


def send_peer_bitmap():

    if MANIFEST is None:
        return

    bitmap = create_bitmap()

    for peer_address in PEERS.values():

        send_packet(
            message_type=CHUNK_BITMAP,
            address=peer_address,
            sequence=get_sequence_num(),
            payload=bitmap
        )


# Heartbeats 
# Peer sending heartbeat to all pears
def send_heartbeat():
    for address in PEERS.values():
        send_packet(
            message_type=PEER_HEARTBEAT,
            address=address,
            sequence=get_sequence_num()
        )


# Activating a dead peer
def handle_heartbeat(peer_id):
    LAST_SEEN[peer_id] = time.time()
    if peer_id in INACTIVE_PEERS:
        INACTIVE_PEERS.remove(peer_id)
        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Peer {peer_id} is active again"
        )


def check_peer_timeouts():

    current_time = time.time()

    for peer_id in PEERS:

        last_seen = LAST_SEEN.get(peer_id, current_time)

        if current_time - last_seen > PEER_TIMEOUT:

            if peer_id not in INACTIVE_PEERS:

                INACTIVE_PEERS.add(peer_id)

                print(
                    f"CLIENT {MY_PEER_ID}: "
                    f"Peer {peer_id} is inactive"
                )


# Chunk Management
def generate_initial_chunks():

    total_chunks = len(MANIFEST["chunks"])

    start_chunk = (MY_PEER_ID - 1) * total_chunks // EXPECTED_PEERS
    end_chunk = MY_PEER_ID * total_chunks // EXPECTED_PEERS

    chunk_width = MANIFEST["chunk_grid"]["chunk_width"]
    chunk_height = MANIFEST["chunk_grid"]["chunk_height"]

    print(
        f"CLIENT {MY_PEER_ID}: "
        f"Generating chunks {start_chunk} to {end_chunk - 1}"
    )

    for chunk_id in range(start_chunk, end_chunk):

        chunk_info = MANIFEST["chunks"][chunk_id]

        first_x = chunk_info["x"]
        first_y = chunk_info["y"]

        chunk = b""

        for row in range(chunk_height):

            y = first_y + row

            for column in range(chunk_width):

                x = first_x + column

                pixel = (x * 17 + y * 31) % 256

                chunk += bytes([pixel])

        apply_chunk(MAP_DATA, chunk, chunk_id)

        save_chunk(chunk_id, chunk)

        RECEIVED_CHUNKS.add(chunk_id)

    print(
        f"CLIENT {MY_PEER_ID}: "
        f"Initial chunks generated successfully"
    )

def request_chunk(chunk_id, peer_id):

    if chunk_id in RECEIVED_CHUNKS:
        return

    if peer_id not in PEERS or peer_id in INACTIVE_PEERS:
        return

    if len(pending_requests) >= MAX_PENDING_REQUESTS:
        return

    peer_address = PEERS[peer_id]

    sequence = get_sequence_num()

    packet = create_packet(
        message_type=CHUNK_REQ,
        sequence_num=sequence,
        peer_id=MY_PEER_ID,
        chunk_id=chunk_id
    )

    pending_requests[sequence] = {
        "chunk_id": chunk_id,
        "peer_id": peer_id,
        "address": peer_address,
        "time": time.time()
    }

    try:

        client.sendto(packet, peer_address)

        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Requesting Chunk {chunk_id} from Peer {peer_id}"
        )

    except OSError:

        del pending_requests[sequence]

        FAILED_PEERS.setdefault(chunk_id, set()).add(peer_id)

def request_missing_chunks():

    for chunk_id in range(len(MANIFEST["chunks"])):

        if len(pending_requests) >= MAX_PENDING_REQUESTS:
            break

        if chunk_id in RECEIVED_CHUNKS:
            continue

        # Don't request a chunk already being downloaded.
        already_requested = any(
            request["chunk_id"] == chunk_id
            for request in pending_requests.values()
        )

        if already_requested:
            continue

        # Find a peer that has the chunk.
        for peer_id, available_chunks in PEER_BITMAPS.items():

            if peer_id not in PEERS:
                continue

            if peer_id in INACTIVE_PEERS:
                continue

            if chunk_id not in available_chunks:
                continue

            if peer_id in FAILED_PEERS.get(chunk_id, set()):
                continue

            request_chunk(chunk_id, peer_id)

            break


def send_chunk(chunk_id, address, received_sequence):

    if chunk_id not in LOCAL_CHUNKS:
        return

    payload = LOCAL_CHUNKS[chunk_id]

    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ValueError("Chunk exceeds maximum payload size")

    send_packet(
        message_type=CHUNK_DATA,
        address=address,
        sequence=received_sequence,
        payload=payload,
        chunk_id=chunk_id
    )

    print(
        f"CLIENT {MY_PEER_ID}: "
        f"Sent Chunk {chunk_id} to {address}"
    )


def save_chunk(chunk_id, payload):

    PEER_CHUNK_DIRECTORY.mkdir(parents=True, exist_ok=True)

    filename = PEER_CHUNK_DIRECTORY / f"chunk_{chunk_id}.bin"

    with open(filename, "wb") as file:
        file.write(payload)

    LOCAL_CHUNKS[chunk_id] = payload


# Retrying timeout requests
def retry_pending_requests():

    current_time = time.time()

    for sequence, request in list(pending_requests.items()):

        elapsed = current_time - request["time"]

        if elapsed < REQUEST_TIMEOUT:
            continue

        chunk_id = request["chunk_id"]
        peer_id = request["peer_id"]

        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Chunk {chunk_id} request to Peer {peer_id} timed out"
        )

        # Mark the peer as failed for this chunk.
        FAILED_PEERS.setdefault(chunk_id, set()).add(peer_id)

        # Remove the expired request.
        del pending_requests[sequence]


# Initializing Map
def initialize_map():

    global MAP_DATA

    width = MANIFEST["width"]
    height = MANIFEST["height"]

    MAP_DATA = bytearray(width * height)

    print(
        f"CLIENT {MY_PEER_ID}: "
        f"Map initialized ({width}x{height})"
    )


def verify_map():

    expected_chunks = {
        chunk["id"] for chunk in MANIFEST["chunks"]
    }

    if RECEIVED_CHUNKS != expected_chunks:
        raise ValueError("Map is missing chunks")

    calculated_hash = hashlib.sha256(MAP_DATA).hexdigest()

    if calculated_hash != MANIFEST["map_sha256"]:
        raise ValueError("Complete map hash mismatch")

    print(
        f"CLIENT {MY_PEER_ID}: "
        f"Complete map verified successfully"
    )


def save_map():

    filename = CHUNK_DIRECTORY / f"map_peer_{MY_PEER_ID}.bin"

    with open(filename, "wb") as file:
        file.write(MAP_DATA)

    print(f"CLIENT {MY_PEER_ID}: Complete map saved")


def send_map_complete():

    packet = create_packet(
        message_type=MAP_COMPLETE,
        sequence_num=get_sequence_num(),
        peer_id=MY_PEER_ID,
        payload=b""
    )

    # Notify the server.
    client.sendto(packet, SERVER_ADDRESS)

    # Notify every known peer.
    for address in PEERS.values():
        client.sendto(packet, address)


#Khaled
def request_manifest():
    current_sequence = get_sequence_num()

    print(f"CLIENT {MY_PEER_ID}: Requesting Manifest from server...")

    packet = create_packet(
    message_type=MANIFEST_REQ,
    sequence_num=current_sequence,
    peer_id=MY_PEER_ID,
    payload=b"Hello Server"
    )

    client.sendto(packet, SERVER_ADDRESS)

    while True:
        (
            message_type,
            received_sequence,
            peer_id,
            payload,
            flags,
            chunk_id,
            timestamp_ms,
            address
        ) = receive_packet()

        if address != SERVER_ADDRESS:
            raise ValueError("ERROR: Response received from unexpected address!!")
        
        if message_type != MANIFEST_DATA:
            raise ValueError("ERROR: Expected MANIFEST_DATA response!!")
        
        if received_sequence != current_sequence:
            raise ValueError("ERROR: Unexpected Sequence Number!!")

        expected_count = None

        index, count = struct.unpack("!HH", payload[:4])
        if expected_count is not None and count != expected_count:
            raise ValueError("Inconsistent manifest part count")
        
        expected_count = count
        MANIFEST_PARTS[index] = payload[4:] 

        if index == expected_count - 1:
            construct_manifest(expected_count)
            break


def construct_manifest(expected_count):
    MANIFEST_BYTES = b"".join(MANIFEST_PARTS[i] for i in range(expected_count))
    MANIFEST = json.loads(MANIFEST_BYTES.decode("utf-8"))
    print(f"CLIENT {MY_PEER_ID}: Manifest constructed successfully.")


def apply_chunk(map_data, payload, chunk_id):
    width = MANIFEST["width"]
    height = MANIFEST["height"]
    chunk_width = MANIFEST["chunk_grid"]["chunk_width"]
    chunk_height = MANIFEST["chunk_grid"]["chunk_height"]

    if not 0 <= chunk_id < len(MANIFEST["chunks"]):
        raise ValueError("Invalid chunk ID")

    chunk_info = MANIFEST["chunks"][chunk_id]
    chunk = payload

    if len(chunk) != chunk_width * chunk_height:
        raise ValueError("Invalid chunk size")

    if hashlib.sha256(chunk).hexdigest() != chunk_info["sha256"]:
        raise ValueError("Chunk hash mismatch")

    first_x = chunk_info["x"]
    first_y = chunk_info["y"]

    if first_x + chunk_width > width or first_y + chunk_height > height:
        raise ValueError("Chunk coordinates outside map")

    for row in range(chunk_height):
        map_start = (first_y + row) * width + first_x
        chunk_start = row * chunk_width
        map_data[map_start:map_start + chunk_width] = (
            chunk[chunk_start:chunk_start + chunk_width]
        )
# End


def handle_packets(
    message_type,
    received_sequence,
    peer_id,
    payload,
    flags,
    chunk_id,
    timestamp_ms,
    address
):
    # Handle packets received from the server.
    if address == SERVER_ADDRESS:

        if message_type == PEER_LIST:
            if received_sequence in pending_init_sequences:
                del pending_init_sequences[received_sequence]
                update_peer_list(payload)

        return

    # Ignore packets from peers that are not in our peer list.
    if peer_id not in PEERS or PEERS[peer_id] != address:
        print(f"CLIENT {MY_PEER_ID}: Packet from unknown peer {address}")
        return

    # Handle heartbeat packets.
    if message_type == PEER_HEARTBEAT:
        handle_heartbeat(peer_id)
        return

    # Handle chunk requests from other peers.
    if message_type == CHUNK_REQ:
        send_chunk(chunk_id, address, received_sequence)
        return

    # Handle received chunk data.
    if message_type == CHUNK_DATA:

        if received_sequence not in pending_requests:
            return

        request_info = pending_requests[received_sequence]

        if request_info["address"] != address:
            return

        if request_info["peer_id"] != peer_id:
            return

        if request_info["chunk_id"] != chunk_id:
            return

        try:
            apply_chunk(MAP_DATA, payload, chunk_id)

            save_chunk(chunk_id, payload)

            RECEIVED_CHUNKS.add(chunk_id)

            del pending_requests[received_sequence]

            print(
                f"CLIENT {MY_PEER_ID}: "
                f"Received Chunk {chunk_id} from Peer {peer_id}"
            )

            send_peer_bitmap()

        except (ValueError, KeyError) as error:
            print(
                f"CLIENT {MY_PEER_ID}: "
                f"Invalid chunk {chunk_id}: {error}"
            )

        return

    # Handle chunk availability advertisements.
    if message_type == CHUNK_BITMAP:
        update_peer_bitmap(peer_id, payload)
        return

    # Handle completion announcements.
    if message_type == MAP_COMPLETE:
        COMPLETED_PEERS.add(peer_id)

        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Peer {peer_id} completed the map"
        )

        return

# ============================================================
# MAIN
# ============================================================

try:

    print("=" * 50)
    print(f"CLIENT {MY_PEER_ID} STARTED")
    print("=" * 50)

    # 1. Register with the server.
    send_init()

    # 2. Request the manifest.
    request_manifest()

    # The original construct_manifest() creates a local variable.
    # This assigns the same manifest data to the global variable
    # without modifying the protected function.
    MANIFEST = json.loads(
        b"".join(
            MANIFEST_PARTS[i]
            for i in range(len(MANIFEST_PARTS))
        ).decode("utf-8")
    )

    # 3. Initialize the map.
    initialize_map()

    # 4. Generate this peer's initial chunks.
    generate_initial_chunks()

    # 5. Advertise available chunks.
    send_peer_bitmap()

    print(f"CLIENT {MY_PEER_ID}: Starting P2P communication...")

    # Use short waits so incoming peer messages are handled promptly.
    client.settimeout(0.2)

    last_init_time = time.time()
    last_heartbeat_time = time.time()
    last_bitmap_time = time.time()
    last_complete_time = 0

    map_finished = False

    while True:

        current_time = time.time()

        # Refresh the peer list.
        if current_time - last_init_time >= PEER_REFRESH_INTERVAL:

            refresh_peer_list()

            last_init_time = current_time

        # Send heartbeats.
        if current_time - last_heartbeat_time >= HEARTBEAT_INTERVAL:

            send_heartbeat()

            last_heartbeat_time = current_time

        # Detect inactive peers.
        check_peer_timeouts()

        # Advertise our available chunks.
        if current_time - last_bitmap_time >= BITMAP_INTERVAL:

            send_peer_bitmap()

            last_bitmap_time = current_time

        # Request missing chunks.
        if not map_finished:

            request_missing_chunks()

            retry_pending_requests()

        # Receive and process one packet.
        try:

            packet_data = receive_packet()

            handle_packets(*packet_data)

        except socket.timeout:
            pass

        # Check whether our own map is complete.
        if not map_finished:

            if len(RECEIVED_CHUNKS) == len(MANIFEST["chunks"]):

                verify_map()

                save_map()

                map_finished = True

                print(
                    f"CLIENT {MY_PEER_ID}: "
                    f"DOWNLOAD COMPLETED"
                )

        # Keep announcing completion so peers that join later
        # can also learn that we have finished.
        if map_finished:

            if current_time - last_complete_time >= COMPLETE_INTERVAL:

                send_map_complete()

                last_complete_time = current_time

            # Stay alive to serve other peers until all four finish.
            if len(COMPLETED_PEERS) + 1 >= EXPECTED_PEERS:

                print(
                    f"CLIENT {MY_PEER_ID}: "
                    f"All peers completed. Shutting down."
                )

                break


except socket.timeout:

    print(f"CLIENT {MY_PEER_ID}: Server did not respond in time")

except (ValueError, TypeError, KeyError, struct.error) as error:

    print(f"CLIENT {MY_PEER_ID}: Protocol/Data Error: {error}")

except OSError as error:

    print(f"CLIENT {MY_PEER_ID}: Socket Error: {error}")

finally:

    print(f"CLIENT {MY_PEER_ID}: Closing socket...")

    client.close()

    print(f"CLIENT {MY_PEER_ID}: Socket closed")
