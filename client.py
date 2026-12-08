import sys
import socket 
import struct
import time
import json
import hashlib
from pathlib import Path # To maintain hard disc
from protocol import *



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
            address
        ) = packet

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


# Khaled
def construct_manifest(expected_count):
    global MANIFEST
    MANIFEST_BYTES = b"".join(MANIFEST_PARTS[i] for i in range(expected_count))
    MANIFEST = json.loads(MANIFEST_BYTES.decode("utf-8"))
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





def handle_packet():
    global ALL_CLIENTS_COMPLETE

    # elif message_type == ALL_COMPLETE:
    #     ALL_CLIENTS_COMPLETE = True
    pass


def main():
    pass


if __name__ == "__main__":
    main()