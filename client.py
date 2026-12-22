import sys
import socket 
import struct
import time
import json
import zlib
import hashlib
from pathlib import Path # To maintain hard disc
from protocol import *
from collections import deque


#DATA EXTRACTION CODE //////////////////////////////////////////////
import csv
import os
import random

# 1. Read runner contract (falls back cleanly during manual local runs)
SEED = int(os.getenv("P2P_SEED", "42"))
RUN_DIR = Path(os.getenv("P2P_RUN_DIR", "."))
RUN_DIR.mkdir(parents=True, exist_ok=True)
random.seed(SEED)

SIGNALING_BYTES = 0
CHUNK_DATA_BYTES = 0
CHUNKS_SERVED = 0

# 2. OS-safe peer directory path (works on both Windows and Linux)
def get_peer_dir(client_id: int) -> Path:
    peer_dir = Path(f"peer_{client_id}")
    peer_dir.mkdir(parents=True, exist_ok=True)
    return peer_dir

# 3. Call once right before client exits
def write_metrics_csv(client_id: int, stats: dict) -> None:
    csv_path = RUN_DIR / f"client_{client_id}_metrics.csv"
    fieldnames = [
        "seed",
        "client_id",
        "completion_time_ms",
        "completion_pct",
        "p2p_transfer_ratio",
        "duplicate_chunk_count",
        "signaling_overhead",
        "mean_rtt_per_peer",
        "chunks_served",
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerow({"seed": SEED, "client_id": client_id, **stats})

# DATA EXTRACTION CODE //////////////////////////////////////////////

# /////////////////////////////////  Put your globals here  /////////////////////////////////

# Client Identification
MY_PEER_ID = int(sys.argv[1]) if len(sys.argv) > 1 else 1
MY_PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 5000 + MY_PEER_ID

# Disc Globals
CHUNK_DIRECTORY = Path(__file__).parent
PEER_CHUNK_DIRECTORY = CHUNK_DIRECTORY / f"peer_{MY_PEER_ID}"

# Address Identification
SERVER_ADDRESS = ("127.0.0.1", 5000)
BIND_IP = "0.0.0.0"

# Socket 
client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
client.bind((BIND_IP, MY_PORT))
client.settimeout(0.01)

# Sequence Number
sequence_counter = 0
SEQUENCE_MAX = 0xFFFFFFFF

# Heartbeats & RTT
HEARTBEAT_INTERVAL = 0.5  # Client sends a probe to every known peer every 0.5 seconds  (used by the main)
PROBE_EXPIRY = 1.0        # An unanswered probe older than this considered as lost
RTT_ALPHA = 0.125	      # How much a new RTT sample changes the average (12.5%).
pending_probes = {}       # {seq: (peer_id, time_sent)}  probes sent, not answered yet
PEER_STATS = {}           # {peer_id: {"rtt": float| None, "sent": int, "acked": int, "lost": int, "last_seen": float}} 

# Manifest (Khaled)
MANIFEST = None
MANIFEST_PARTS = {}

# State Authority (Khaled)
ALL_CLIENTS_COMPLETE = False

#Peer Discovery & Bitmaps (Belall)
PEERS = {}  # {peer_id: (ip, port)}
PEER_BITMAPS = {}  # {peer_id: bitmap}
LOCAL_CHUNKS = {}  # {chunk_id: chunk_data}
INACTIVE_PEERS = set()  # Set of peer_ids that are considered inactive
pending_init_sequences = {} # {sequence_num: time_sent}
PEER_REFRESH_INTERVAL = 1.0  # Interval to refresh peer list
BITMAP_INTERVAL = 0.5  # Interval to send bitmap updates
MIN_BITMAP_GAP = 0.1  # Minimum time gap between bitmap updates to the same peer
INIT_RETRY_INTERVAL = 0.5  # Interval to retry sending INIT messages to peers
INIT_MAX_RETRIES = 10  # Maximum number of INIT retries before considering a peer inactive
INIT_SEQ_EXPIRY = 5.0  # Time after which an unanswered INIT counts as lost
_last_bitmap_sent = {}  # {peer_id: last_sent_time} to track last bitmap sent time for each peer


pending_requests = {}   # {sequence_num: {"chunk_id": chunk_id, "peer_id": peer_id, "time", time}}
MAX_PENDING_REQUESTS = 32
TRIED_PEERS = {}  # {chunk_id: set of peer_ids that didn't answer in time}
REQUEST_TIMEOUT = 0.5 # seconds to wait for a chunk before trying the next peer
DUPLICATES = {} # {chunk_id: duplicate}
CHUNKS_FROM = {} # {location: [chunk ids]}
CHUNK_ACK_TIMEOUT = 0.5      # wait this long for an ACK before resending
MAX_CHUNK_RETRIES = 3        # total sends per chunk before giving up
unacked_chunks = {}          # {(requester_address, seq): {"chunk_id": chunk_id, "time": float, "tries": int}}

PEER_TIMEOUT = 3.0     # no heartbeat for this long = peer considered dead (about 6 missed rounds)
# INACTIVE_PEERS = set() # peers currently considered dead

# Peer retry backoff
PEER_RETRY_BASE = 0.5
PEER_RETRY_MAX = 4.0


LOSS_WEIGHT = 4 # How packet loss affects the peer's score
MAP_DATA = None
COMPLETED_PEERS = set()

         

MAX_PACKETS_PER_LOOP = 200 
# Chunk globals (Ziad)


# Fares: Any packet that arrives during send_init() or request_manifest() when receive_packet() is called
# but is not the expected response is discarded.
# These packets should not disappear
DEFERRED_PACKETS = deque()

# Fares
def mark_peer_failed(chunk_id, peer_id):
    now = time.monotonic()

    failures = TRIED_PEERS.setdefault(chunk_id, {})

    previous_retry = failures.get(peer_id)

    if previous_retry is None:
        delay = PEER_RETRY_BASE

    else:
        # Increase the backoff after repeated failures
        previous_delay = max(
            PEER_RETRY_BASE,
            previous_retry - now
        )

        delay = min(
            previous_delay * 2,
            PEER_RETRY_MAX
        )

    # Small random jitter prevents synchronized retries
    delay *= random.uniform(0.9, 1.1)

    failures[peer_id] = now + min(delay, PEER_RETRY_MAX)

    print(
        f"CLIENT {MY_PEER_ID}: Peer {peer_id} failed for "
        f"Chunk {chunk_id}. Retrying after {delay:.2f}s."
    )

def peer_retry_allowed(chunk_id, peer_id):
    retry_time = TRIED_PEERS.get(
        chunk_id, {}
    ).get(peer_id, 0)

    return time.monotonic() >= retry_time


# Ziad: Basic sending packet function over UDP
def send_packet(msg_type, dest_address, sequence_num, payload=b"", flags=0, chunk_id=0):
    """ Builds a protocol packet and send it to the destiation address
        Returns true if packet was handed successfully to OS, else returns false"""
    global SIGNALING_BYTES

    try:
        packet = create_packet(
            message_type= msg_type,
            sequence_num= sequence_num,
            peer_id= MY_PEER_ID,
            payload= payload,
            flags= flags,
            chunk_id= chunk_id
        )

        client.sendto(packet, dest_address)
        print(f"[{time.time():.3f}] TX type={msg_type} seq={sequence_num} dst={dest_address} chunk={chunk_id} flags={flags} len={len(payload)}")
        if msg_type in (CHUNK_BITMAP, PEER_HEARTBEAT):
            SIGNALING_BYTES += len(packet)
        return True

    except (OSError, ValueError, TypeError) as error:
        print(f"CLIENT {MY_PEER_ID}: send to {dest_address} failed: {error}!!")
        return False


# Ziad: Basic receiving pacekt function over UDP
def receive_packet():
    """ Receives one datagram on the socket and parses it
        Returns a tuple with the parsed fields and the sender's address,
        or None if nothing arrived or the packet was invalid """

    try:
        packet, address = client.recvfrom(2048)
    except socket.timeout:
        return None
    except OSError:
        return None

    try:
        (
        msg_type,
        sequence_num,
        peer_id,
        payload,
        flags,
        chunk_id,
        timestamp_ms
        ) = parse_packet(packet)

    except (ValueError, TypeError) as error:
        print(f"CLIENT {MY_PEER_ID}: ERROR: dropped invalid packet from {address}: {error}!!")
        return None

    print(f"[{time.time():.3f}] RX type={msg_type} seq={sequence_num} src={address} peer={peer_id} chunk={chunk_id} flags={flags} len={len(payload)}")

    return (
        msg_type,
        sequence_num,
        peer_id,
        payload,
        flags,
        chunk_id,
        timestamp_ms,
        address
    )


# Ziad: Use this function whenever you want to generate a new sequence number
def get_sequence_num():
    global sequence_counter
    sequence_counter += 1

    if sequence_counter > SEQUENCE_MAX:
        sequence_counter = 1

    return sequence_counter


# Ziad: Helper Function for heartbeats
def new_peer_stats(current_time):
    return {"rtt": None, "acked": 0, "lost": 0, "last_seen": current_time}

# Ziad: Sending heartbeat to every known peer
def send_heartbeat():
    current_time = time.monotonic()

    for sequence_num, (peer_id, sent_at) in list(pending_probes.items()):
        if current_time - sent_at > PROBE_EXPIRY:
            del pending_probes[sequence_num]
            PEER_STATS.setdefault(peer_id, new_peer_stats(current_time))["lost"] += 1

    for peer_id, address in PEERS.items():
        PEER_STATS.setdefault(peer_id, new_peer_stats(current_time))
        sequence_num = get_sequence_num()
        pending_probes[sequence_num] = (peer_id, current_time)
        sent = send_packet(msg_type=PEER_HEARTBEAT, dest_address=address, sequence_num=sequence_num)



# Ziad: Handling received heartbeat
def handle_heartbeat(received_packet):
    (
        message_type,
        received_sequence,
        peer_id,
        payload,
        flags,
        chunk_id,
        timestamp_ms,
        address
    ) = received_packet

    if PEERS.get(peer_id) != address:
        return

    current_time = time.monotonic()

    if peer_id in INACTIVE_PEERS:
        INACTIVE_PEERS.discard(peer_id)
        print(f"CLIENT {MY_PEER_ID}: Peer {peer_id} is active again.")

    # Any heartbeat, question or answer, proves the peer is alive right now
    PEER_STATS.setdefault(peer_id, new_peer_stats(current_time))["last_seen"] = current_time

    # Their probe: echo it back with the same sequence number and ACK
    if not (flags & ACK):
        sent = send_packet(msg_type=PEER_HEARTBEAT, dest_address=address, sequence_num=received_sequence, flags=ACK)
        return

    # Their answer to our probe
    probe = pending_probes.pop(received_sequence, None)

    if probe is None or probe[0] != peer_id:
        return

    rtt = current_time - probe[1]
    stats = PEER_STATS[peer_id]
    stats["acked"] += 1
    stats["rtt"] = rtt if stats["rtt"] is None else (1 - RTT_ALPHA) * stats["rtt"] + RTT_ALPHA * rtt

# NOTE! (Fares)
# There is one important server-side requirement for request_manifest():
# The server must retransmit the manifest parts when it receives a repeated MANIFEST_REQ with the same sequence number.
# It must also retain the original part count and use the same sequence number for every part of that manifest response.
# Otherwise, client-side retries cannot recover missing parts.

# Khaled
def request_manifest():
    print(f"CLIENT {MY_PEER_ID}: Requesting Manifest from server...")
    MANIFEST_PARTS.clear()
    expected_count = None
    current_sequence = get_sequence_num()
    while True:
        sent = send_packet(
            msg_type=MANIFEST_REQ,
            dest_address=SERVER_ADDRESS,
            sequence_num=current_sequence,
            payload=b"",
        )
        if not sent:
            time.sleep(0.05)
            continue

        request_deadline = time.monotonic() + REQUEST_TIMEOUT

        while time.monotonic() < request_deadline:
            packet = receive_packet()
            if packet is None:
                continue

            (
                message_type,
                received_sequence,
                peer_id,
                payload,
                flags,
                chunk_id,
                timestamp_ms,
                address,
            ) = packet

            if address != SERVER_ADDRESS:
                DEFERRED_PACKETS.append(packet)
                continue
            if message_type != MANIFEST_DATA:
                DEFERRED_PACKETS.append(packet)
                continue
            if received_sequence != current_sequence:
                DEFERRED_PACKETS.append(packet)
                continue
            if flags & ACK:
                continue
            if len(payload) < 4:
                continue

            index, count = struct.unpack("!HH", payload[:4])
            if count == 0 or index >= count:
                continue
            if expected_count is not None and count != expected_count:
                continue

            expected_count = count
            MANIFEST_PARTS[index] = payload[4:]

            send_packet(
                msg_type=MANIFEST_DATA,
                dest_address=SERVER_ADDRESS,
                sequence_num=current_sequence,
                payload=str(index).encode("utf-8"),
                flags=ACK,
            )

            if len(MANIFEST_PARTS) == expected_count:
                construct_manifest(expected_count)
                return


# Khaled
def construct_manifest(expected_count):
    global MANIFEST
    MANIFEST_BYTES = b"".join(MANIFEST_PARTS[i] for i in range(expected_count))
    MANIFEST = json.loads(zlib.decompress(MANIFEST_BYTES).decode("utf-8"))
    print(f"CLIENT {MY_PEER_ID}: Manifest constructed successfully.")


# Khaled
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

    if hashlib.blake2s(chunk, digest_size=16).hexdigest() != chunk_info["blake2s"]:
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

#Belal: Handle incoming packets
def send_init():
    """ Sends INIT messages to all known peers and tracks the sequence numbers for retries. """
    print(f"CLIENT {MY_PEER_ID}: Sending INIT ...")
    pending_init_sequences.clear()  # Clear previous pending sequences  

    outstanding = set()
    for attempt in range(INIT_MAX_RETRIES):
        sequence = get_sequence_num()
        pending_init_sequences[sequence] = time.monotonic()  #records the sequence so we can only accept its = reply
        outstanding.add(sequence)

        sent = send_packet(
            msg_type=INIT,
            dest_address=SERVER_ADDRESS,
            sequence_num=sequence,
            payload=b"Hello Server"
        )

        if not sent:
            pending_init_sequences.pop(sequence, None)  # Remove if sending failed
            time.sleep (INIT_RETRY_INTERVAL)
            continue

        deadline = time.monotonic() + INIT_RETRY_INTERVAL #wait max 500ms

        while time.monotonic() < deadline:
            packet = receive_packet()

            if packet is None:
                continue

            (   message_type,
                received_sequence,
                peer_id,
                payload,
                flags,
                chunk_id,
                timestamp_ms,
                address
                ) = packet #unpack the received packet

            if address != SERVER_ADDRESS:
                print(f"CLIENT {MY_PEER_ID}: Received packet from unexpected address {address}. Ignoring.")
                continue

            if message_type != PEER_LIST:
                print(f"CLIENT {MY_PEER_ID}: Expected PEER_LIST response, got {message_type}. Ignoring.")
                continue

            if received_sequence != sequence:
                print(f"CLIENT {MY_PEER_ID}: Unexpected Sequence Number {received_sequence}. Ignoring.")
                continue

            # Fares: Only accept responses from the server
            if address == SERVER_ADDRESS and (
                message_type == PEER_LIST
                and received_sequence in outstanding
            ):
                pending_init_sequences.pop(sequence, None)  #Remove the sequence from pending since we got a response
                update_peer_list(payload)  # Update the peer list with the received payload
                print(f"CLIENT {MY_PEER_ID}: Initialization completed (attempt {attempt})")
                return True # Exit the function after successfully receiving the peer list

            # Fares: Preserve packets belonging to other operations
            DEFERRED_PACKETS.append(packet)


        pending_init_sequences.pop(sequence, None)  # Remove the sequence from pending if no response was received
        outstanding.discard(sequence)
        print(f"CLIENT {MY_PEER_ID}: INIT attempt {attempt} timed out, retrying...")

    raise TimeoutError(f"CLIENT {MY_PEER_ID}: Failed to receive PEER_LIST after {INIT_MAX_RETRIES} attempts.")

def update_peer_list(payload):
    try:
        received_peers = json.loads(payload.decode("utf-8")) #decode bytes to text
    except (UnicodeDecodeError, json.JSONDecodeError) as e:  #throws away corrupted loads
        print(f"CLIENT {MY_PEER_ID}: Failed to decode peer list: {e}")
        return

    old_peers = PEERS.copy()  # Keep a copy of the old peer list for comparison
    PEERS.clear()  # Clear the current peer list
    now = time.monotonic()  # Current time for last_seen updates

    for peer in received_peers:
        peer_id = int(peer["peer_id"])
        address = tuple(peer["address"])  # Convert list to tuple for address

        if peer_id == MY_PEER_ID:
            continue  # Skip self

        PEERS[peer_id] = address  # Update the peer list with the new address

        if peer_id not in PEER_STATS: #defaults
            PEER_STATS[peer_id] = {
                "rtt": None, 
                "sent": 0, 
                "acked": 0, 
                "lost": 0, 
                "last_seen": now}

    for peer_id in list(PEER_BITMAPS):
        if peer_id not in PEERS:
            del PEER_BITMAPS[peer_id]  # Remove bitmap for peers no longer in the list

    for peer_id in list(PEER_STATS):                         #Same cleanup for Ziad's stats dictionary
        if peer_id not in PEERS:                             #If server removed this peer...
            del PEER_STATS[peer_id]                          #...delete its stats entry
            INACTIVE_PEERS.discard(peer_id)                  #...and remove it from the dead-peer set

    if old_peers != PEERS:                                  
        print(f"CLIENT {MY_PEER_ID}: Peer list updated -> {PEERS}")
        if LOCAL_CHUNKS:                                     # If we already own chunks, immediately tell new peers
            send_peer_bitmap(force=True)

def refresh_peer_list():
    now = time.monotonic()

    for seq, sent_time in list(pending_init_sequences.items()):
        if now - sent_time > INIT_SEQ_EXPIRY:
            del pending_init_sequences[seq]  # Remove expired sequences

    sequence = get_sequence_num()
    pending_init_sequences[sequence] = now  # Track the new sequence number

    sent = send_packet(
        msg_type=INIT,
        dest_address=SERVER_ADDRESS,
        sequence_num=sequence,
        payload=b"Hello Server"
    )

    if not sent:
        pending_init_sequences.pop(sequence, None)  # Remove if sending failed

def create_bitmap():    #Compresses up to 256 owned chunks into a compact 32-byte binary mask
    if MANIFEST is None:
        return b"\x00" * 32  # Return an empty bitmap if manifest is not available

    total_chunks = len(MANIFEST["chunks"])
    bitmap = bytearray((total_chunks + 7) // 8)  # Initialize a 32-byte bitmap
    
    for chunk_id in LOCAL_CHUNKS:
        if 0 <= chunk_id < total_chunks:
            byte_index = chunk_id // 8
            bit_index = chunk_id % 8
            bitmap[byte_index] |= (1 << bit_index)  # Set the corresponding bit

    return bytes(bitmap)  # Return the bitmap as an immutable bytes object

def update_peer_bitmap(peer_id, bitmap):  #Converts a neighbor's 32-byte bitmap back into a fast Python set
    if MANIFEST is None:
        return  # Do nothing if manifest is not available

    total_chunks = len(MANIFEST["chunks"])
    expected_size = (total_chunks + 7) // 8

    if len(bitmap) != expected_size:
        print(f"CLIENT {MY_PEER_ID}: Received bitmap of unexpected size from peer {peer_id}. Ignoring.")
        return

    available_chunks = set()    #makes a set for available chunks

    for chunk_id in range(total_chunks):
        byte_index = chunk_id // 8
        bit_index = chunk_id % 8

        if bitmap[byte_index] & (1 << bit_index):  # Check if the bit is set
            available_chunks.add(chunk_id)

    PEER_BITMAPS[peer_id] = available_chunks  # Update the peer's bitmap in the dictionary

def send_peer_bitmap(force=False):  #Broadcasts our bitmap to active neighbors
    global _last_bitmap_sent

    if MANIFEST is None:
        return  # Do nothing if manifest is not available

    now = time.monotonic()

    if not force and (now - _last_bitmap_sent.get(MY_PEER_ID, 0) < MIN_BITMAP_GAP):
        return  # Skip sending if the minimum gap has not passed

    bitmap = create_bitmap()
    if not bitmap:
        return  # Do nothing if bitmap creation failed

    _last_bitmap_sent[MY_PEER_ID] = now  # Update the last sent time for this client

    for peer_id, peer_address in PEERS.items():
        if peer_id == MY_PEER_ID or peer_id in INACTIVE_PEERS:
            continue  # Skip sending to self

        send_packet(
            msg_type=CHUNK_BITMAP,
            dest_address=peer_address,
            sequence_num=get_sequence_num(),
            payload=bitmap
        )


# Calculates peer score for every known peer
def peer_score(peer_id):
    stats = PEER_STATS.get(peer_id)

    if stats is None or stats["rtt"] is None:
        return float("inf")

    # Calculating loss
    total = stats["acked"] + stats["lost"]
    loss = stats["lost"] / total if total else 0

    # peer_score = rtt * (1+ loss_weight * loss)
    return stats["rtt"] * (1 + LOSS_WEIGHT * loss)


# Is there already an outstanding request for this chunk
def is_pending(chunk_id):
    return any(r["chunk_id"] == chunk_id for r in pending_requests.values())


# Peer requesting chunk from another peer
def request_chunk_from_peer(peer_id, chunk_id):
    # Checking if peer exists and has the chunk in its bitmap
    if peer_id not in PEERS:
        return False

    if chunk_id not in PEER_BITMAPS.get(peer_id, set()):
        return False

    # Maximum pending requests is acheived and chunk already is pending
    if len(pending_requests) >= MAX_PENDING_REQUESTS or is_pending(chunk_id):
        return False

    peer_address = PEERS[peer_id]
    sequence_num = get_sequence_num()

    sent = send_packet(msg_type= CHUNK_REQ, dest_address=peer_address, sequence_num=sequence_num, flags=RETRANSMIT if chunk_id in TRIED_PEERS else 0, chunk_id= chunk_id)

    if not sent:
        return False

    # Storing the request
    pending_requests[sequence_num] = {
        "address": peer_address,
        "chunk_id": chunk_id,
        "peer_id": peer_id,
        "time": time.monotonic()
    }

    print(f"CLIENT {MY_PEER_ID}: Requested Chunk {chunk_id} from Peer {peer_id}.")
    return True
    

# Peer requesting chunk from server
def request_chunk_from_server(chunk_id):
    # Maximum pending requests is acheived and chunk already is pending
    if len(pending_requests) >= MAX_PENDING_REQUESTS or is_pending(chunk_id):
        return False

    sequence_num = get_sequence_num()

    sent = send_packet(msg_type= CHUNK_REQ, dest_address=SERVER_ADDRESS, sequence_num=sequence_num, flags=RETRANSMIT if chunk_id in TRIED_PEERS else 0, chunk_id= chunk_id)

    if not sent:
        return False

     # Storing the request
    pending_requests[sequence_num] = {
        "address": SERVER_ADDRESS,
        "chunk_id": chunk_id,
        "peer_id": None,
        "time": time.monotonic()
    }

    print(f"CLIENT {MY_PEER_ID}: Requested Chunk {chunk_id} from Server.")
    return True


# Peer requesting chunk in general
def request_chunk(chunk_id):
    # Already have it, or a request is already on its way
    if chunk_id in LOCAL_CHUNKS or is_pending(chunk_id):
        return False

    #Peers that already failed to answer for this chunk are skipped
    # tried = TRIED_PEERS.get(chunk_id, set())

    # Peers whose bitmap says they have the chunk
    candidate_peers = [
        peer_id for peer_id, chunks in PEER_BITMAPS.items()
        if peer_id in PEERS
        and peer_id not in INACTIVE_PEERS
        and chunk_id in chunks
        and peer_retry_allowed(chunk_id, peer_id)
    ]

    # Lowest score (best RTT and loss) first
    for peer_id in sorted(candidate_peers, key=peer_score):
        if request_chunk_from_peer(peer_id, chunk_id):
            return True

    # No peer left to ask: the server is the last resort
    return request_chunk_from_server(chunk_id)


# Peer asks for every chunk
def request_missing_chunks():
    # Nothing to do until the manifest has been downloaded
    if MANIFEST is None:
        return

    # Maximum pending requests is acheived
    for chunk_id in range(len(MANIFEST["chunks"])):
        if len(pending_requests) >= MAX_PENDING_REQUESTS:
            return

        # request_chunk skips chunks we already have or already requested
        request_chunk(chunk_id)


def retry_pending_requests():
    current_time = time.monotonic()

    for seq, request in list(pending_requests.items()):

        # Still within its time limit: leave it
        if current_time - request["time"] < REQUEST_TIMEOUT:
            continue

        #Timed out: remove it so the chunk can be requested again
        del pending_requests[seq]

        peer_id = request["peer_id"]
        chunk_id = request["chunk_id"]

        if peer_id is not None:
            #TRIED_PEERS.setdefault(request["chunk_id"], set()).add(request["peer_id"])
            mark_peer_failed(chunk_id, peer_id)
            print(f"CLIENT {MY_PEER_ID}: "
                f"Chunk {chunk_id} request to "
                f"Peer {peer_id} timed out.")
        else:
            print(f"CLIENT {MY_PEER_ID}: "
                f"Chunk {chunk_id} request to Server timed out.")


def process_received_chunk(received_seq, chunk_id, payload, address, sender_peer_id):
    global CHUNK_DATA_BYTES

    # The map must exist before a chunk can be applied
    if MAP_DATA is None:
        return False

    # Accept data only from the server or from a known peer
    if address != SERVER_ADDRESS and address not in PEERS.values():
        return False

    # This reply finishes its request (it may already be gone if it timed out)
    pending_requests.pop(received_seq, None)

    # Duplicate chunk
    if chunk_id in LOCAL_CHUNKS:
        DUPLICATES[chunk_id] = DUPLICATES.get(chunk_id, 0) + 1
        print(f"CLIENT {MY_PEER_ID}: Duplicate Chunk {chunk_id} from {address} ({chunk_id}: {DUPLICATES[chunk_id]} duplicates)")
        send_chunk_ack(chunk_id, address, received_seq)
        return False

    # New chunk
    try:
        apply_chunk(MAP_DATA, payload, chunk_id)
        save_chunk(chunk_id, payload)        # disk and memory (LOCAL_CHUNKS)
        CHUNK_DATA_BYTES += len(payload)

    except (ValueError, KeyError, OSError) as error:
        print(f"CLIENT {MY_PEER_ID}: ERROR bad Chunk {chunk_id}: {error}!!")
        return False

    #Other requests still waiting for this chunk are now pointless
    for seq in [s for s, r in pending_requests.items() if r["chunk_id"] == chunk_id]:
        del pending_requests[seq]

    # The chunk is finished, so forget which peers were tried for it
    TRIED_PEERS.pop(chunk_id, None)
    # Remember where it came from (feeds p2p_transfer_ratio and the >75% test)
    source = "server" if address == SERVER_ADDRESS else f"peer_{sender_peer_id}"
    CHUNKS_FROM.setdefault(source, []).append(chunk_id)

    print(f"CLIENT {MY_PEER_ID}: Successfully received Chunk {chunk_id} from {source}.")

    # Tell the other peers our bitmap changed
    send_peer_bitmap()
    send_chunk_ack(chunk_id, address, received_seq)
    return True


def send_chunk(chunk_id, address, received_seq):
    global CHUNKS_SERVED
    # Look up the chunk in memory (None if peer doesn't have it)
    payload = LOCAL_CHUNKS.get(chunk_id)

    if payload is None:
        print(f"CLIENT {MY_PEER_ID}: Chunk {chunk_id} requested but not available.")
        return False

    sent = send_packet(
        msg_type=CHUNK_DATA,
        dest_address=address,
        sequence_num=received_seq,
        payload=payload,
        chunk_id=chunk_id
    )

    if sent:
        CHUNKS_SERVED += 1  
        # Remember it until the requester sends an ACK
        unacked_chunks[(address, received_seq)] = {
            "chunk_id": chunk_id,
            "time": time.monotonic(),
            "tries": 1
        }
        print(f"CLIENT {MY_PEER_ID}: Sent Chunk {chunk_id} to {address}")

    return sent


# Saving a received chunk locally after validating it
def save_chunk(chunk_id, payload):
    # Disc Storage
    # PEER_CHUNK_DIRECTORY.mkdir(parents=True, exist_ok=True)

    # filename = PEER_CHUNK_DIRECTORY / f"chunk_{chunk_id}.bin"

    # with open(filename, "wb") as file:
    #     file.write(payload)

    # MEMORY STORAGE
    LOCAL_CHUNKS[chunk_id] = payload


def send_chunk_ack(chunk_id, address, seq):
    send_packet(
        msg_type=CHUNK_DATA,
        dest_address=address,
        sequence_num=seq,
        flags=ACK,
        chunk_id=chunk_id
    )


def handle_chunk_ack(address, seq):
    unacked_chunks.pop((address, seq), None)


def retransmit_unacked():
    current_time = time.monotonic()

    for key, info in list(unacked_chunks.items()):

        # Still within the time limit: keep waiting
        if current_time - info["time"] < CHUNK_ACK_TIMEOUT:
            continue

        address, seq = key


        # Too many sends: the peer is probably dead (churn test), so stop resending
        if info["tries"] >= MAX_CHUNK_RETRIES:
            del unacked_chunks[key]
            print(f"CLIENT {MY_PEER_ID}: Giving up on Chunk {info['chunk_id']} to {address}")
            continue

        # Resend the same chunk with the RETRANSMIT flag
        send_packet(
            msg_type=CHUNK_DATA,
            dest_address=address,
            sequence_num=seq,
            payload=LOCAL_CHUNKS[info["chunk_id"]],
            flags=RETRANSMIT,
            chunk_id=info["chunk_id"]
        )

        info["time"] = current_time        # restart the 500 ms timer
        info["tries"] += 1
        print(f"CLIENT {MY_PEER_ID}: Retransmitted Chunk {info['chunk_id']} to {address} "
              f"(try {info['tries']})")


def initialize_map():
    global MAP_DATA

    width = MANIFEST["width"]
    height = MANIFEST["height"]

    MAP_DATA = bytearray(width * height)   # bytearray, because apply_chunk writes slices into it

    print(f"CLIENT {MY_PEER_ID}: Map initialized ({width}x{height})")


# Check that the map is complete and correct. Returns True or False.
def verify_map():

    total_chunks = len(MANIFEST["chunks"])

    # 1. Every chunk must be present
    if len(LOCAL_CHUNKS) != total_chunks:
        return False

    # 2. The whole map must match the BLAKE2s digest in the manifest
    calculated_hash = hashlib.blake2s(MAP_DATA, digest_size=16).hexdigest()

    if calculated_hash != MANIFEST["map_digest"]:
        print(f"CLIENT {MY_PEER_ID}: ERROR complete map hash mismatch!!")
        return False

    # print(f"CLIENT {MY_PEER_ID}: Complete map verified successfully.")
    return True


# Write the finished map to disk: map_peer_<id>.bin next to the script.
def save_map():
    filename = RUN_DIR / f"map_peer_{MY_PEER_ID}.bin"

    with open(filename, "wb") as file:
        file.write(MAP_DATA)

    print(f"CLIENT {MY_PEER_ID}: Complete map saved to {filename}")


# Announce MAP_COMPLETE to the server (state authority) and to every peer.
# Called repeatedly after completion, because UDP can lose it.
def send_map_complete():
    # Server: it validates the final global state
    send_packet(msg_type=MAP_COMPLETE, dest_address=SERVER_ADDRESS,
                sequence_num=get_sequence_num())


def check_peer_timeouts():
    current_time = time.monotonic()

    for peer_id in list(PEERS):
        stats = PEER_STATS.get(peer_id)

        # Never heard from or probed yet: nothing to judge
        if stats is None:
            continue

        # Already marked dead, or still within the time limit
        if peer_id in INACTIVE_PEERS or current_time - stats["last_seen"] <= PEER_TIMEOUT:
            continue

        INACTIVE_PEERS.add(peer_id)
        PEER_BITMAPS.pop(peer_id, None)
        print(f"CLIENT {MY_PEER_ID}: Peer {peer_id} is inactive.")

        for seq in [s for s, r in pending_requests.items() if r["peer_id"] == peer_id]:
            del pending_requests[seq]


def handle_packet():
    global ALL_CLIENTS_COMPLETE

    for _ in range(MAX_PACKETS_PER_LOOP):

        if DEFERRED_PACKETS:
            packet = DEFERRED_PACKETS.popleft()
        else:
            packet = receive_packet()

        if packet is None:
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
        ) = packet

        # Packet came from the server
        if address == SERVER_ADDRESS:

            if message_type == PEER_LIST:
                update_peer_list(payload)

            elif message_type == CHUNK_DATA:
                process_received_chunk(received_sequence, chunk_id, payload, address, peer_id)

            elif message_type == ALL_COMPLETE:
                ALL_CLIENTS_COMPLETE = True
                print(f"CLIENT {MY_PEER_ID}: Server confirmed all clients completed.")

            continue

        # Packet came from a peer
        if PEERS.get(peer_id) != address:
            continue

        if message_type == PEER_HEARTBEAT:
            handle_heartbeat(packet)

        elif message_type == CHUNK_BITMAP:
            update_peer_bitmap(peer_id, payload)

        elif message_type == CHUNK_REQ:
            send_chunk(chunk_id, address, received_sequence)

        elif message_type == CHUNK_DATA:
            if flags & ACK:
                handle_chunk_ack(address, received_sequence)      # I am the holder
            else:
                process_received_chunk(received_sequence, chunk_id, payload, address, peer_id)



def main():
    start_time = time.perf_counter()
    completion_time_ms = None
    map_verified = False


    try:
        print(f"\nCLIENT {MY_PEER_ID}: Starting P2P client...")

        # Initialize connection with the server and discover peers
        send_init()

        # Request the manifest from the server
        request_manifest()

        # Initialize the map using the manifest dimensions
        initialize_map()

        # Start the main loop
        last_heartbeat = 0
        last_refresh = 0
        last_bitmap = 0
        last_request = 0
        last_complete = 0

        print(f"CLIENT {MY_PEER_ID}: Starting chunk download...")

        while True:
            current_time = time.monotonic()

            # Handle Incoming Packet
            handle_packet()

            # Send heartbeats and measure peer RTT
            if current_time - last_heartbeat >= HEARTBEAT_INTERVAL:
                send_heartbeat()
                last_heartbeat = current_time

            # Refresh the peer list
            if current_time - last_refresh >= PEER_REFRESH_INTERVAL:
                refresh_peer_list()
                last_refresh = current_time

            # Update peer activity
            check_peer_timeouts()

            # Retry requests that timed out
            retry_pending_requests()

            # Request missing chunks
            if current_time - last_request >= 0.02:
                request_missing_chunks()
                last_request = current_time

            # Broadcast peer's bitmap periodically
            if current_time - last_bitmap >= BITMAP_INTERVAL:
                send_peer_bitmap()
                last_bitmap = current_time

            # Retransmit chunks that haven't been acknowledged
            # retransmit_unacked()

            # Check whether all chunks have been received
            # Verify & save map once when all chunks arrive
            if not map_verified and MANIFEST is not None and len(LOCAL_CHUNKS) == len(MANIFEST["chunks"]):
                if verify_map():
                    completion_time_ms = (time.perf_counter() - start_time) * 1000.0
                    map_verified = True
                    save_map()
                    print(f"CLIENT {MY_PEER_ID}: Map verified in {completion_time_ms:.2f} ms.")
                else:
                    print(f"CLIENT {MY_PEER_ID}: Map verification failed.")

            # Announce completion until server confirms all peers finished
            if map_verified:
                if current_time - last_complete >= 0.5:
                    send_map_complete()
                    last_complete = current_time

                if ALL_CLIENTS_COMPLETE:
                    print(f"CLIENT {MY_PEER_ID}: All peers completed the map!")
                    break

    except KeyboardInterrupt:
        print(f"\nCLIENT {MY_PEER_ID}: Shutting down...")

    except Exception as error:
        print(f"CLIENT {MY_PEER_ID}: ERROR: {error}")

    finally:
        elapsed_ms = (
            completion_time_ms
            if completion_time_ms is not None
            else (time.perf_counter() - start_time) * 1000.0
        )
        total_chunks = len(MANIFEST["chunks"]) if MANIFEST is not None else 0
        completion_pct = (len(LOCAL_CHUNKS) / total_chunks * 100.0) if total_chunks > 0 else 0.0

        total_received = sum(len(ids) for ids in CHUNKS_FROM.values())
        peer_received = sum(len(ids) for src, ids in CHUNKS_FROM.items() if src != "server")
        p2p_transfer_ratio = (peer_received / total_received) if total_received > 0 else 0.0

        duplicate_chunk_count = sum(DUPLICATES.values())
        signaling_overhead = (SIGNALING_BYTES / CHUNK_DATA_BYTES) if CHUNK_DATA_BYTES > 0 else 0.0

        valid_rtts_ms = [s["rtt"] * 1000.0 for s in PEER_STATS.values() if s["rtt"] is not None]
        mean_rtt_per_peer = (sum(valid_rtts_ms) / len(valid_rtts_ms)) if valid_rtts_ms else 0.0

        stats = {
            "completion_time_ms": round(elapsed_ms, 2),
            "completion_pct": round(completion_pct, 2),
            "p2p_transfer_ratio": round(p2p_transfer_ratio, 4),
            "duplicate_chunk_count": duplicate_chunk_count,
            "signaling_overhead": round(signaling_overhead, 4),
            "mean_rtt_per_peer": round(mean_rtt_per_peer, 2),
            "chunks_served": CHUNKS_SERVED,
        }
        write_metrics_csv(MY_PEER_ID, stats)

        client.close()
        print(f"CLIENT {MY_PEER_ID}: Client stopped.")



if __name__ == "__main__":
    main()