import sys
import socket 
import struct
import time
import json
import zlib
import hashlib
from pathlib import Path # To maintain hard disc
from protocol import *

#DATA EXTRACTION CODE //////////////////////////////////////////////
import csv
import os
import random

# 1. Read runner contract (falls back cleanly during manual local runs)
SEED = int(os.getenv("P2P_SEED", "42"))
RUN_DIR = Path(os.getenv("P2P_RUN_DIR", "."))
RUN_DIR.mkdir(parents=True, exist_ok=True)
random.seed(SEED)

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
        "retransmissions",
        "signaling_bytes",
        "avg_rtt_ms",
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
PROBE_EXPIRY = 1.0        # An unanswered probe older than this counts as lost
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

PEER_REFRESH_INTERVAL = 2.0  # Interval to refresh peer list
BITMAP_INTERVAL = 0.5  # Interval to send bitmap updates
MIN_BITMAP_GAP = 0.1  # Minimum time gap between bitmap updates to the same peer
INIT_RETRY_INTERVAL = 0.5  # Interval to retry sending INIT messages to peers
INIT_MAX_RETRIES = 10  # Maximum number of INIT retries before considering a peer inactive
INIT_SEQ_EXPIRY = 5.0  # Time after which an unanswered INIT counts as lost
_last_bitmap_sent = {}  # {peer_id: last_sent_time} to track last bitmap sent time for each peer

# Ziad: Basic sending packet function over UDP
def send_packet(msg_type, dest_address, sequence_num, payload=b"", flags=0, chunk_id=0):
    """ Builds a protocol packet and send it to the destiation address
        Returns true if packet was handed successfully to OS, else returns false"""

    try:
        packet = create_packet(
            message_type= msg_type,
            sequence_num= sequence_num,
            peer_id= MY_PEER_ID,
            payload= payload,
            flags= flags,
            chunk_id= chunk_id
        )

        client.sendto(packet, dest_address)  # Sending the UDP datagram to the destination address 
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

        request_deadline = time.monotonic() + 0.5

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
                continue
            if message_type != MANIFEST_DATA:
                continue
            if received_sequence != current_sequence:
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

    for attempt in range(INIT_MAX_RETRIES):
        sequence = get_sequence_num()
        pending_init_sequences[sequence] = time.monotonic()  #records the sequence so we can only accept its = reply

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

            pending_init_sequences.pop(sequence, None)  #Remove the sequence from pending since we got a response
            update_peer_list(payload)  # Update the peer list with the received payload
            print(f"CLIENT {MY_PEER_ID}: Initialization completed (attempt {attempt})")
            return True # Exit the function after successfully receiving the peer list

        pending_init_sequences.pop(sequence, None)  # Remove the sequence from pending if no response was received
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


def handle_packet():
    global ALL_CLIENTS_COMPLETE

    # elif message_type == ALL_COMPLETE:
    #     ALL_CLIENTS_COMPLETE = True
    pass


def main():
    pass


if __name__ == "__main__":
    main()