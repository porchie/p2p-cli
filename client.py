import hashlib
import json
import logging
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Optional

log = logging.getLogger("client")


CONNECT_TIMEOUT = 5   
RECV_TIMEOUT = 30   # seconds to wait for a response (chunks can be large)
BUFFER_SIZE = 65536
MAX_MSG_BYTES = 4 * 1024 * 1024   #4 MB
SEARCH_WORKERS = 10   # parallel search threads
DOWNLOAD_WORKERS = 4    # parallel chunk-fetch threads
MAX_CHUNK_RETRIES = 3   # how many peers to try before giving up on a chunk



def send_message(host, port, msg, timeout=RECV_TIMEOUT):
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(CONNECT_TIMEOUT)
            try:
                sock.connect((host, port))
            except (socket.timeout, ConnectionRefusedError, OSError) as e:
                raise ConnectionError(f"Cannot connect to {host}:{port} - {e}") from e

            sock.settimeout(timeout)
            sock.sendall((json.dumps(msg) + "\n").encode())

            raw = b""
            while True:
                chunk = sock.recv(BUFFER_SIZE)
                if not chunk:
                    break
                raw += chunk
                if len(raw) > MAX_MSG_BYTES:
                    raise ValueError(f"Response from {host}:{port} exceeded {MAX_MSG_BYTES} bytes")
                if b"\n" in raw:
                    break

            if not raw.strip():
                raise ValueError(f"Empty response from {host}:{port}")

            try:
                return json.loads(raw.strip())
            except json.JSONDecodeError as e:
                raise ValueError(f"Bad JSON from {host}:{port}: {e}") from e

    except socket.timeout as e:
        raise TimeoutError(f"Timeout waiting for response from {host}:{port}") from e


class BootClient:
    
    
    def __init__(self, host, port, my_port, my_ip=None):
        self.host = host
        self.port = port
        self.my_port = my_port
        self.my_ip = my_ip   # if wanna advertise a specific ip to boot


    def register(self):
        msg = {"type": "REGISTER", "port": self.my_port}
        if self.my_ip:
            msg["ip"] = self.my_ip
        try:
            resp = send_message(self.host, self.port, msg, timeout=10)
            if resp.get("status") == "ok":
                log.info(f"Registered with bootstrap {self.host}:{self.port} "
                         f"(TTL={resp.get('ttl', '?')}s)")
                return True
            else:
                log.warning(f"Bootstrap register failed: {resp.get('message')}")
                return False
        except (ConnectionError, TimeoutError, ValueError) as e:
            log.error(f"Cannot reach bootstrap server: {e}")
            return False

    def get_peers(self):
        msg = {"type": "GET_PEERS", "port": self.my_port}
        try:
            resp = send_message(self.host, self.port, msg, timeout=10)
            if resp.get("status") == "ok":
                peers = resp.get("peers", [])
                log.info(f"Got {len(peers)} peer(s) from bootstrap")
                return peers
            else:
                log.warning(f"GET_PEERS failed: {resp.get('message')}")
                return []
        except (ConnectionError, TimeoutError, ValueError) as e:
            log.error(f"Cannot fetch peers from bootstrap: {e}")
            return []
