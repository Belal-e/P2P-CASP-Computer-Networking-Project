import struct
import time

# Header Format (16 Bytes)
"""|Protocol ID (2B)| Version (1B)| Message Type (1B)| Sequence Number (4B)|
   | Peer ID (2B)| Payload Length (2B)| Flags (1B)| Chunk ID (1B)| Time Stamp (2B)|"""

HEADER_FORMAT = "!HBBIHHBBH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

PROTOCOL_ID = 0x4341
VERSION = 0x1

# Message Types
INIT = 0
PEER_LIST = 1
PEER_HEARTBEAT = 2
CHUNK_BITMAP = 3
CHUNK_REQ = 4
CHUNK_DATA = 5
MAP_COMPLETE = 6
MANIFEST_REQ = 7
MANIFEST_DATA = 8
ALL_COMPLETE = 9

VALID_MESSAGE_TYPES = {
    INIT, PEER_LIST, PEER_HEARTBEAT,
    CHUNK_BITMAP, CHUNK_REQ, CHUNK_DATA, MAP_COMPLETE,
    MANIFEST_REQ, MANIFEST_DATA, ALL_COMPLETE
}

# Flags
ACK = 0x01
RETRANSMIT = 0x02

MAX_PAYLOAD_SIZE = 1200 - HEADER_SIZE
#MAX_TTL_MS = 500


# Creating Packet
def create_packet(message_type, sequence_num, peer_id, payload = b"", flags = 0, chunk_id = 0):
    if message_type not in VALID_MESSAGE_TYPES:
        raise ValueError("ERROR: Invalid Message Type!!")

    if not (0 <= sequence_num <= 0xFFFFFFFF):
        raise ValueError("ERROR: Invalid Sequence Number!!")

    if not (0 <= peer_id <= 0xFFFF):
        raise ValueError("ERROR: Invalid Peer ID!!")

    if not isinstance(payload, bytes):
        raise TypeError("ERROR: Payload must be bytes!!")
    
    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ValueError("ERROR: Payload exceeds 1200 Bytes!!")

    if flags & ~(0x0 | ACK | RETRANSMIT):
        raise ValueError("ERROR: Invalid Flag!!")

    if not (0 <= chunk_id <= 0xFF):
        raise ValueError("ERROR: Invalid Chunk ID!!")


    time_stamp_ms = int(time.time() * 1000) & 0xFFFF   # Getting only right most 16 bits

    header = struct.pack(
         HEADER_FORMAT,
         PROTOCOL_ID,
         VERSION,
         message_type,
         sequence_num,
         peer_id,
         len(payload),
         flags,
         chunk_id,
         time_stamp_ms
    )

    return header + payload



# Parsing a received packet
def parse_packet(packet):
    if len(packet) < HEADER_SIZE:
        raise ValueError("ERROR: Packet is too Short!!")

    if not isinstance(packet, bytes):
        raise TypeError("ERROR: Packet must be bytes!!")

    header = packet[:HEADER_SIZE]

    (
        protocol_id,
        version,
        message_type,
        sequence_num,
        peer_id,
        payload_length,
        flags,
        chunk_id,
        timestamp_ms
    ) = struct.unpack(HEADER_FORMAT, header)

    if protocol_id != PROTOCOL_ID:
        raise ValueError("ERROR: Invalid Protocol ID!!")

    if version != VERSION:
        raise ValueError("ERROR: Unsupported Protocol Version!!")

    if message_type not in VALID_MESSAGE_TYPES:
        raise ValueError("ERROR: Invalid Message Type!!")

    if flags & ~(ACK | RETRANSMIT):
        raise ValueError("ERROR: Invalid Flags")

    if payload_length > MAX_PAYLOAD_SIZE:
        raise ValueError("ERROR: Payload exceeds 1200 Bytes")

    payload = packet[HEADER_SIZE:]
    
    if len(payload) != payload_length:
        raise ValueError("ERROR: Payload Length Mismatch")

    # Checking packet TTL
    # current_time_ms = int(time.time() * 1000) & 0xFFFF
    # packet_age = (current_time_ms - timestamp_ms) & 0xFFFF

    # if packet_age > MAX_TTL_MS:
    #     raise ValueError("ERROR: Packet is Expired")

    return (
        message_type,
        sequence_num,
        peer_id,
        payload,
        flags,
        chunk_id,
        timestamp_ms
    )