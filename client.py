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

HEARTBEAT_INTERVAL = 5  # Send heartbeat to peers every 5 seconds
PEER_TIMEOUT = 15 # Consider a peer as inactive if no heartbeat received for 15 seconds

BITMAP_INTERVAL = 2  # Advertise locally available chunks every 2 seconds using CHUNK_BITMAP
PEER_REFRESH_INTERVAL = 2  # Contact the server every 2 seconds to refresh the peer list using INIT
COMPLETE_INTERVAL = 2 # Announce MAP_COMPLETE every 2 seconds after finishing the map.

REQUEST_TIMEOUT = 5  # If a requested chunk doesn't arrive within 5 seconds, consider that request timed out.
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

SERVER_RETRY_AFTER = {}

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

    for peer_id, peer_address in PEERS.items():
        if peer_id == MY_PEER_ID:
            continue

        try:
            send_packet(
                message_type=CHUNK_BITMAP,
                address=peer_address,
                sequence=get_sequence_num(),
                payload=bitmap
            )
        except OSError as error:
            print(
                f"CLIENT {MY_PEER_ID}: "
                f"Could not send bitmap to Peer {peer_id}: {error}"
            )


# Heartbeats 
# Peer sending heartbeat to all pears
def send_heartbeat():
    for peer_id, address in PEERS.items():
        if peer_id == MY_PEER_ID:
            continue

        try:
            send_packet(
                message_type=PEER_HEARTBEAT,
                address=address,
                sequence=get_sequence_num()
            )
        except OSError as error:
            print(
                f"CLIENT {MY_PEER_ID}: "
                f"Could not send heartbeat to Peer {peer_id}: {error}"
            )


# Activating a dead peer
def handle_heartbeat(peer_id):

    LAST_SEEN[peer_id] = time.time()

    if peer_id in INACTIVE_PEERS:

        INACTIVE_PEERS.remove(peer_id)

        for failed_peers in FAILED_PEERS.values():
            failed_peers.discard(peer_id)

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
def request_chunk(chunk_id, peer_id):

    if chunk_id in RECEIVED_CHUNKS:
        return False

    if peer_id not in PEERS or peer_id in INACTIVE_PEERS:
        return False

    if len(pending_requests) >= MAX_PENDING_REQUESTS:
        return False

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
        "source": "peer",
        "time": time.time()
    }

    try:

        client.sendto(packet, peer_address)

        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Requesting Chunk {chunk_id} from Peer {peer_id}"
        )

        return True

    except OSError:

        del pending_requests[sequence]

        FAILED_PEERS.setdefault(chunk_id, set()).add(peer_id)

        return False

def request_chunk_from_server(chunk_id):

    if chunk_id in RECEIVED_CHUNKS:
        return False

    if len(pending_requests) >= MAX_PENDING_REQUESTS:
        return False

    current_time = time.time()

    retry_time = SERVER_RETRY_AFTER.get(chunk_id, 0)

    if current_time < retry_time:
        return False

    sequence = get_sequence_num()

    packet = create_packet(
        message_type=CHUNK_REQ,
        sequence_num=sequence,
        peer_id=MY_PEER_ID,
        chunk_id=chunk_id
    )

    pending_requests[sequence] = {
        "chunk_id": chunk_id,
        "peer_id": None,
        "address": SERVER_ADDRESS,
        "source": "server",
        "time": current_time
    }

    try:

        client.sendto(packet, SERVER_ADDRESS)

        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Requesting Chunk {chunk_id} from SERVER"
        )

        return True

    except OSError:

        del pending_requests[sequence]

        SERVER_RETRY_AFTER[chunk_id] = (
            time.time() + REQUEST_TIMEOUT
        )

        return False


def request_missing_chunks():

    total_chunks = len(MANIFEST["chunks"])

    if not PEER_BITMAPS:
        return

    start = ((MY_PEER_ID - 1) * total_chunks) // EXPECTED_PEERS
    end = (MY_PEER_ID * total_chunks) // EXPECTED_PEERS

    chunk_order = (
        list(range(start, end))
        + list(range(0, start))
        + list(range(end, total_chunks))
    )

    for chunk_id in chunk_order:

        if len(pending_requests) >= MAX_PENDING_REQUESTS:
            break

        if chunk_id in RECEIVED_CHUNKS:
            continue

        pending_peer_request = any(
            request["chunk_id"] == chunk_id
            and request["source"] == "peer"
            for request in pending_requests.values()
        )

        if pending_peer_request:
            continue

        requested_from_peer = False

        for peer_id, available_chunks in PEER_BITMAPS.items():

            if peer_id not in PEERS:
                continue

            if peer_id in INACTIVE_PEERS:
                continue

            if chunk_id not in available_chunks:
                continue

            if peer_id in FAILED_PEERS.get(chunk_id, set()):
                continue

            if request_chunk(chunk_id, peer_id):
                requested_from_peer = True
                break

        if requested_from_peer:
            continue

        pending_server_request = any(
            request["chunk_id"] == chunk_id
            and request["source"] == "server"
            for request in pending_requests.values()
        )

        if not pending_server_request:
            request_chunk_from_server(chunk_id)

def process_received_chunk(received_sequence, chunk_id, payload, address):

    if received_sequence not in pending_requests:
        return

    request_info = pending_requests[received_sequence]

    if request_info["address"] != address:
        return

    if request_info["chunk_id"] != chunk_id:
        return

    try:

        apply_chunk(MAP_DATA, payload, chunk_id)

        save_chunk(chunk_id, payload)

        RECEIVED_CHUNKS.add(chunk_id)

        for sequence, request in list(pending_requests.items()):
            if request["chunk_id"] == chunk_id:
                del pending_requests[sequence]

        SERVER_RETRY_AFTER.pop(chunk_id, None)

        if request_info["source"] == "server":

            print(
                f"CLIENT {MY_PEER_ID}: "
                f"Received Chunk {chunk_id} from SERVER"
            )

        else:

            print(
                f"CLIENT {MY_PEER_ID}: "
                f"Received Chunk {chunk_id} from Peer "
                f"{request_info['peer_id']}"
            )

        send_peer_bitmap()

    except (ValueError, KeyError) as error:

        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Invalid chunk {chunk_id}: {error}"
        )

def send_chunk(chunk_id, address, received_sequence):

    if chunk_id not in LOCAL_CHUNKS:
        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Requested Chunk {chunk_id} is not available locally."
        )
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

        chunk_id = request["chunk_id"]

        if chunk_id in RECEIVED_CHUNKS:
            del pending_requests[sequence]
            continue

        elapsed = current_time - request["time"]

        if elapsed >= REQUEST_TIMEOUT:

            del pending_requests[sequence]

            if request["source"] == "peer":

                peer_id = request["peer_id"]

                FAILED_PEERS.setdefault(chunk_id, set()).add(peer_id)

                print(
                    f"CLIENT {MY_PEER_ID}: "
                    f"Chunk {chunk_id} request to Peer {peer_id} timed out"
                )

            else:

                SERVER_RETRY_AFTER[chunk_id] = (
                    current_time + REQUEST_TIMEOUT
                )

                print(
                    f"CLIENT {MY_PEER_ID}: "
                    f"Chunk {chunk_id} request to SERVER timed out"
                )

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

    return True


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

    try:
        client.sendto(packet, SERVER_ADDRESS)
    except OSError as error:
        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Could not notify server: {error}"
        )

    for peer_id, address in PEERS.items():
        if peer_id == MY_PEER_ID:
            continue

        try:
            client.sendto(packet, address)
        except OSError as error:
            print(
                f"CLIENT {MY_PEER_ID}: "
                f"Could not notify Peer {peer_id}: {error}"
            )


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


def handle_packets():

    try:
        packet_info = receive_packet()

    except socket.timeout:
        return

    except ValueError as error:
        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Ignoring invalid packet: {error}"
        )
        return

    except OSError as error:
        if getattr(error, "winerror", None) == 10054:
            return
        raise

    if packet_info is None:
        return

    (
        message_type,
        received_sequence,
        peer_id,
        payload,
        flags,
        chunk_id,
        timestamp_ms,
        address
    ) = packet_info

    if address == SERVER_ADDRESS:

        if message_type == PEER_LIST:

            if received_sequence not in pending_init_sequences:
                return

            del pending_init_sequences[received_sequence]

            update_peer_list(payload)

        elif message_type == CHUNK_DATA:

            process_received_chunk(
                received_sequence,
                chunk_id,
                payload,
                address
            )

        return

    if peer_id not in PEERS:
        return

    if PEERS[peer_id] != address:
        return

    LAST_SEEN[peer_id] = time.time()

    if message_type == PEER_HEARTBEAT:

        handle_heartbeat(peer_id)

    elif message_type == CHUNK_REQ:

        send_chunk(chunk_id, address, received_sequence)

    elif message_type == CHUNK_DATA:

        process_received_chunk(
            received_sequence,
            chunk_id,
            payload,
            address
        )

    elif message_type == CHUNK_BITMAP:

        update_peer_bitmap(peer_id, payload)

    elif message_type == MAP_COMPLETE:

        COMPLETED_PEERS.add(peer_id)

        print(
            f"CLIENT {MY_PEER_ID}: "
            f"Peer {peer_id} completed the map."
        )
# ==========================================
# Main
# =========================================

if __name__ == "__main__":

    try:

        # 1. Initialize connection with the server
        send_init()

        # 2. Request the map manifest
        request_manifest()

        # Reconstruct the global manifest
        MANIFEST = json.loads(
            b"".join(
                MANIFEST_PARTS[i]
                for i in range(len(MANIFEST_PARTS))
            ).decode("utf-8")
        )

        print("Manifest loaded successfully.")

        # 3. Initialize an empty map
        initialize_map()

        # 4. Start with no chunks
        LOCAL_CHUNKS.clear()
        RECEIVED_CHUNKS.clear()
        pending_requests.clear()
        PEER_BITMAPS.clear()
        FAILED_PEERS.clear()
        COMPLETED_PEERS.clear()
        LAST_SEEN.clear()
        INACTIVE_PEERS.clear()

        # Advertise our initially empty bitmap
        send_peer_bitmap()

        # 5. Main execution loop
        last_heartbeat = 0
        last_bitmap = 0
        last_peer_refresh = 0
        last_completion = 0

        map_completed = False

        while True:

            current_time = time.time()

            # ----------------------------------
            # Refresh peer list
            # ----------------------------------

            if current_time - last_peer_refresh >= PEER_REFRESH_INTERVAL:

                refresh_peer_list()

                last_peer_refresh = current_time

            # ----------------------------------
            # Send heartbeats
            # ----------------------------------

            if current_time - last_heartbeat >= HEARTBEAT_INTERVAL:

                send_heartbeat()

                last_heartbeat = current_time

            # ----------------------------------
            # Detect inactive peers
            # ----------------------------------

            check_peer_timeouts()

            # ----------------------------------
            # Broadcast our bitmap periodically
            # ----------------------------------

            if current_time - last_bitmap >= BITMAP_INTERVAL:

                send_peer_bitmap()

                last_bitmap = current_time

            # ----------------------------------
            # Request missing chunks
            # ----------------------------------

            if not map_completed:

                request_missing_chunks()

            # ----------------------------------
            # Retry timed-out requests
            # ----------------------------------

            retry_pending_requests()

            # ----------------------------------
            # Receive and process packets
            # ----------------------------------

            handle_packets()

            # ----------------------------------
            # Verify and save completed map
            # ----------------------------------

            if not map_completed:

                expected_chunks = {
                    chunk["id"] for chunk in MANIFEST["chunks"]
                }

                if RECEIVED_CHUNKS == expected_chunks:

                    if verify_map():

                        save_map()

                        map_completed = True

                        send_map_complete()

                        last_completion = time.time()

                        print(
                            "Map completed and verified successfully."
                        )

                        print(
                            f"CLIENT {MY_PEER_ID}: "
                            "Staying online to serve other peers."
                        )

            # ----------------------------------
            # Announce completion periodically
            # ----------------------------------

            if map_completed:

                current_time = time.time()

                if current_time - last_completion >= COMPLETE_INTERVAL:

                    send_map_complete()

                    last_completion = current_time

                # ----------------------------------
                # Check whether all peers completed
                # ----------------------------------

                if (
                    len(PEERS) >= EXPECTED_PEERS - 1
                    and all(
                        peer_id in COMPLETED_PEERS
                        for peer_id in PEERS
                    )
                ):

                    print(
                        f"CLIENT {MY_PEER_ID}: "
                        "All peers completed. Shutting down."
                    )

                    break

            time.sleep(0.1)

    except KeyboardInterrupt:

        print("\nClient stopped by user.")

    except Exception as error:

        print(f"Client error: {error}")

    finally:

        client.close()