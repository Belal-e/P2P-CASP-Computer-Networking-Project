import socket
import time
import sys

from protocol import (
    create_packet,
    parse_packet,
    INIT, INIT_ACK,
    DATA, DATA_ACK
)

SERVER_IP = "127.0.0.1"
SERVER_PORT = 5000

SERVER_ADDRESS = (SERVER_IP, SERVER_PORT)
try:
    MY_PEER_ID = int(sys.argv[1])
except IndexError:
    MY_PEER_ID = 1

BUFFER_SIZE = 2048
TIMEOUT = 5

# Creating UDP Socket
client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
client.settimeout(TIMEOUT)

# Initialization Exchange
def send_init():
    print("CLIENT: Sending INIT...")

    # Creating Packet
    packet = create_packet(
        message_type = INIT,
        sequence_num = 1,
        peer_id = MY_PEER_ID,
        payload = b"Hello Server"
    )

    # Sending Packet to Server
    client.sendto(packet, SERVER_ADDRESS)

    # Receiving the Response
    response, address = client.recvfrom(BUFFER_SIZE)
    message_type, sequence_num, peer_id, payload = parse_packet(response)

    if message_type != INIT_ACK:
        raise ValueError(f"ERROR: Unexpected Message Type!! Expected INIT_ACK, instead got {message_type}")

    if sequence_num != 1:
        raise ValueError(f"ERROR: Unexpected Sequence Number!! Expected 1, instead got {sequence_num}")

    if peer_id != MY_PEER_ID:
        raise ValueError(f"ERROR: Unexpected Peer ID!! Expected \"{MY_PEER_ID}\", instead got \"{peer_id}\"")

    if address != SERVER_ADDRESS:
        raise ValueError(f"ERROR: Response received from unexpected address!!")
    
    print("CLIENT: Received INIT_ACK", payload.decode())


# Data Exchange
def send_data():
    print("CLIENT: Sending DATA...")

    message = "Hello! this is phase 1"

    # Creating Packet
    packet = create_packet(
        message_type = DATA,
        sequence_num = 2,
        peer_id = MY_PEER_ID,
        payload = message.encode("utf-8")
    )

    # Sending Packet to Server
    client.sendto(packet, SERVER_ADDRESS) 
    response, address = client.recvfrom(BUFFER_SIZE)
    message_type, sequence_num, peer_id, payload = parse_packet(response)

    if message_type != DATA_ACK:
        raise ValueError(f"ERROR: Unexpected Message Type!! Expected DATA_ACK, instead got {message_type}")
    
    if sequence_num != 2:
        raise ValueError(f"ERROR: Expected Sequence Number!! Expected 2, instead got {sequence_num}")
    
    if peer_id != MY_PEER_ID:
        raise ValueError(f"ERROR: Unexpected Peer ID!! Expected \"{MY_PEER_ID}\", instead got \"{peer_id}\"")
    
    if address != SERVER_ADDRESS:
        raise ValueError(f"ERROR: Response received from unexpected address!!")
        
    print("CLIENT: Received DATA_ACK:", payload.decode())


try:
    send_init()
    send_data()

except socket.timeout:
    print("EXCEPTION: Server did not respond within", TIMEOUT, "seconds")    

except ValueError as error:
    print("EXCEPTION: Protocol Error", error)

finally:
    print("Closing Client Socket...")
    time.sleep(1)
    client.close()
    print("Client Socket Closed")
