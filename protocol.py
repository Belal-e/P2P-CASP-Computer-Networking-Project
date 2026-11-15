import struct # Used to convert python values into a specific binary format

# Message Format
"""|Protocol ID (2B)|Version (1B)|Message Type (1B)|
Sequence Number (2B)|Peer ID (4B)|Payload Length (2B)|"""

HEADER_FORMAT = "!HBBHIH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT) # 12 Bytes

PROTOCOL_ID = 0xABCD
VERSION = 1

# Message Types
INIT = 1       # Client asking for initializing communication
INIT_ACK = 2   # Server acknowledging initialization
DATA = 3       # Client sending data
DATA_ACK = 4   # Server acknowledging receiving data

VALID_MESSAGE_TYPES = {INIT, INIT_ACK, DATA, DATA_ACK}


# Converting information into packet that can be sent
def create_packet(message_type, sequence_num, peer_id, payload=b""):

    if message_type not in VALID_MESSAGE_TYPES:
        raise ValueError("ERROR: Invalid message type!!")

    if len(payload) > 1200:
        raise ValueError("ERROR: Payload exceeds 1200 Bytes!!")

    header = struct.pack(
        HEADER_FORMAT,
        PROTOCOL_ID,
        VERSION,
        message_type,
        sequence_num,
        peer_id,
        len(payload)
    )

    return header + payload


# Reading Packet and Extracting its Information
def parse_packet(packet):

    if len(packet) < HEADER_SIZE:
        raise ValueError("ERROR: Packet is too short!!")

    header = packet[:HEADER_SIZE]

    (
        protocol_id,
        version,
        message_type,
        sequence_num,
        peer_id,
        payload_length
    ) = struct.unpack(HEADER_FORMAT, header)

    if protocol_id != PROTOCOL_ID:
        raise ValueError("ERROR: Invalid Protocol ID!!")

    if version != VERSION:
        raise ValueError("ERROR: Unsupported protocol version!!")

    if message_type not in VALID_MESSAGE_TYPES:
        raise ValueError("ERROR: Invalid message type!!")

    if payload_length > 1200:
        raise ValueError("ERROR: Payload exceeds 1200 Bytes!!")

    payload = packet[HEADER_SIZE:]

    if len(payload) != payload_length:
        raise ValueError("ERROR: Payload length mismatch!!")

    return message_type, sequence_num, peer_id, payload