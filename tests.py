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

script_dir = Path(__file__).parent

def baseline():
    max_clients = 4
    server = subprocess.Popen([sys.executable, script_dir / "server.py"])
    clients = []

    time.sleep(0.2)

    try:
        clients = [
            subprocess.Popen([sys.executable, script_dir / "client.py", str(peer_id)])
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
        print(f"Completion Time: {(10**3)*elapsed:.3f}ms - {elapsed:.3f}s")
        logging.info(f"BASELINE --- Client Count: {max_clients} - Completion Time: {(10**3)*elapsed:.5f}ms - {elapsed:.3f}s")
        server.terminate()
        server.wait()


def moderate_loss():
    max_clients = 4
    server = subprocess.Popen([sys.executable, script_dir / "server.py"])
    clients = []
    # Insert netem command to simulate moderate packet loss (e.g., 5% loss)
    time.sleep(0.2)

    try:
        clients = [
            subprocess.Popen([sys.executable, script_dir / "client.py", str(peer_id)])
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
        print(f"Completion Time: {(10**3)*elapsed:.3f}ms - {elapsed:.3f}s")
        logging.info(f"MODERATE LOSS --- Client Count: {max_clients} - Completion Time: {(10**3)*elapsed:.5f}ms - {elapsed:.3f}s")
        server.terminate()
        server.wait()
    

if __name__ == "__main__":
    choice = input("Choose test (Baseline, Moderate Loss, Asymmetric Delay, Peer Churn): ").strip().lower()
    if choice in ("baseline", "base"):
        baseline()
    elif choice in ("moderate loss", "moderate"):
        moderate_loss()