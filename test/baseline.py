import subprocess
import sys
import time
import logging
from pathlib import Path

logging.basicConfig(
    filename="app.log",
    encoding="utf-8",
    filemode="a",  # "a" appends (default); use "w" to overwrite on each run
    level=logging.INFO,  # Captures INFO, WARNING, ERROR, and CRITICAL
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)

max_clients = 4

script_dir = Path(__file__).parent.parent

server = subprocess.Popen([sys.executable, script_dir / "server.py"])
clients = []

time.sleep(0.25)

try:
    clients = [
        subprocess.Popen([sys.executable, script_dir / "client.py", str(peer_id), str(5000 + peer_id)])
        for peer_id in range(1, max_clients + 1)
    ]
    start_time = time.time()
    for client in clients:
        client.wait()
finally:
    for client in clients:
        if client.poll() is None:
            client.terminate()
    for client in clients:
        client.wait()

    elapsed = time.time() - start_time
    print(f"Completion Time: {(10**3)*elapsed:.3f}ms")
    logging.info(f"Client Count: {max_clients} - Completion Time: {(10**3)*elapsed:.5f}ms")
    server.terminate()
    server.wait()
