import json
import socket
import sys
import struct

from protocol import (
    create_packet,
    parse_packet,
    INIT,
    PEER_LIST,
    CHUNK_REQ,
    CHUNK_DATA,
    MAX_PAYLOAD_SIZE,
    MANIFEST_REQ,
    MANIFEST_DATA
)


# Server Configuration
SERVER_IP = "127.0.0.1"
SERVER_PORT = 5000

SERVER_ADDRESS = (SERVER_IP, SERVER_PORT)


# Seeder Configuration
SEEDER_IP = "127.0.0.1"
SEEDER_PORT = 5000

SEEDER_ADDRESS = (SEEDER_IP, SEEDER_PORT)


# Client Configuration
try:
    MY_PEER_ID = int(sys.argv[1])
except IndexError:
    MY_PEER_ID = 1

try:
    MY_PORT = int(sys.argv[2])
except IndexError:
    MY_PORT = 5001

BUFFER_SIZE = 2048
TIMEOUT = 5

MANIFEST = None
MANIFEST_PARTS = dict()

# Sequence Number
sequence_num = 0

# Pending Chunk Requests
pending_requests = {}       # (Requested Chunk, Expected Response Address)
 

# Generating Sequence Number
def get_sequence_num():
    global sequence_num
    sequence_num += 1
    return sequence_num


# Creating UDP Socket
client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
client.bind(("0.0.0.0", MY_PORT))
client.settimeout(TIMEOUT)


# Receiving & Parsing Packet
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


# Initializing Exchange
def send_init():
    print(f"CLIENT {MY_PEER_ID}: Sending INIT...")

    current_sequence = get_sequence_num()

    packet = create_packet(
        message_type=INIT,
        sequence_num=current_sequence,
        peer_id=MY_PEER_ID,
        payload=b"Hello Server"
    )

    # Sending INIT to Server
    client.sendto(packet, SERVER_ADDRESS)

    # Receiving Server Response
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

    if message_type != PEER_LIST:
        raise ValueError("ERROR: Expected PEER_LIST response!!")

    if received_sequence != current_sequence:
        raise ValueError("ERROR: Unexpected Sequence Number!!")

    # if peer_id != 0:
    #     raise ValueError("ERROR: Response did not come from the Server!!")

    print(f"CLIENT {MY_PEER_ID}: Received PEER_LIST")
    print(f"CLIENT {MY_PEER_ID}: Peer list payload:", payload.decode())


# Requesting a Chunk from a Seeder
def request_chunk(chunk_id):
    print(f"CLIENT {MY_PEER_ID}: Requesting Chunk", chunk_id, "...")

    current_sequence = get_sequence_num()

    packet = create_packet(
        message_type=CHUNK_REQ,
        sequence_num=current_sequence,
        peer_id=MY_PEER_ID,
        chunk_id=chunk_id
    )

    # Sending CHUNK_REQ to Seeder
    client.sendto(packet, SEEDER_ADDRESS)

    # Saving Request Information
    pending_requests[current_sequence] = (
        chunk_id,
        SEEDER_ADDRESS
    )


# Sending a Chunk to Another Peer
def send_chunk(chunk_id, destination_address, received_sequence):
    print(f"CLIENT {MY_PEER_ID}: Sending Chunk", chunk_id, "to", destination_address)

    filename = "chunk_" + str(chunk_id) + ".bin"

    # Reading the Chunk
    with open(filename, "rb") as file:
        payload = file.read()

    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ValueError("ERROR: Chunk exceeds maximum payload size!!")

    # Creating CHUNK_DATA Packet
    packet = create_packet(
        message_type=CHUNK_DATA,
        sequence_num=received_sequence,
        peer_id=MY_PEER_ID,
        payload=payload,
        chunk_id=chunk_id
    )

    # Sending CHUNK_DATA to Requesting Peer
    client.sendto(packet, destination_address)

    print(f"CLIENT {MY_PEER_ID}: Chunk", chunk_id, "sent successfully")
    print(f"CLIENT {MY_PEER_ID}: Sent", len(payload), "Bytes")


# Saving a Received Chunk
def save_chunk(chunk_id, payload):
    filename = "chunk_" + str(chunk_id) + ".bin"

    with open(filename, "wb") as file:
        file.write(payload)

    print(f"CLIENT {MY_PEER_ID}: Chunk saved as", filename)


# Handling Received Packets
def handle_packet(
    message_type,
    received_sequence,
    peer_id,
    payload,
    flags,
    chunk_id,
    timestamp_ms,
    address
):

    # Handling Incoming Chunk Request
    if message_type == CHUNK_REQ:

        print(f"CLIENT {MY_PEER_ID}: Received CHUNK_REQ from", address)

        send_chunk(
            chunk_id,
            address,
            received_sequence
        )

    # Handling Received Chunk Data
    elif message_type == CHUNK_DATA:

        print(f"CLIENT {MY_PEER_ID}: Received CHUNK_DATA from", address)

        if received_sequence not in pending_requests:
            print(f"CLIENT {MY_PEER_ID}: Unexpected CHUNK_DATA packet")
            return

        requested_chunk, expected_address = pending_requests[received_sequence]

        if address != expected_address:
            print(f"CLIENT {MY_PEER_ID}: Chunk received from unexpected peer")
            return

        if chunk_id != requested_chunk:
            print(f"CLIENT {MY_PEER_ID}: Received an unexpected Chunk ID")
            return

        # Removing Completed Request
        del pending_requests[received_sequence]

        print(f"CLIENT {MY_PEER_ID}: Received Chunk", chunk_id)
        print(f"CLIENT {MY_PEER_ID}: Chunk Size:", len(payload), "Bytes")

        save_chunk(chunk_id, payload)

    else:
        print(f"CLIENT {MY_PEER_ID}: Unexpected Message Type:", message_type)


# Listening for Incoming Requests and Chunk Data
def listen_for_packets():
    print(f"CLIENT {MY_PEER_ID}: Listening for incoming packets...")

    while True:
        try:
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

            handle_packet(
                message_type,
                received_sequence,
                peer_id,
                payload,
                flags,
                chunk_id,
                timestamp_ms,
                address
            )

        except socket.timeout:
            continue

        except (ValueError, TypeError) as error:
            print("EXCEPTION: Protocol Error:", error)

        except OSError as error:
            print("EXCEPTION: Socket or File Error:", error)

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

# Main Program
try:
    # Initializing with Server
    send_init()

    # Request map manifest
    request_manifest()

    # Requesting a Chunk
    request_chunk(1)

    # Listening for Incoming Requests and Responses
    listen_for_packets()

except socket.timeout:
    print("EXCEPTION: Server did not respond within", TIMEOUT, "seconds")

except (ValueError, TypeError) as error:
    print("EXCEPTION: Protocol Error:", error)

except OSError as error:
    print("EXCEPTION: Socket or File Error:", error)

finally:
    print("Closing Client Socket...")
    client.close()
    print("Client Socket Closed")
