import socket
import argparse
import time
import threading
import json
import logging


DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 6000
PEER_TTL = 60
BUF_SIZE = 2**12
CLN_INT = 15


logging.basicConfig(
    format="%(asctime)s  %(levelname)-8s %(message)s",
    datefmt="%H:%M:%S",
    level=logging.INFO,
)
log = logging.getLogger("bootstrap")


class PeerReg:
    def __init__(self):
        self._peers = {}
        self._lock = threading.Lock()

    def register(self, ip, port):
        k = f"{ip}:{port}"
        with self._lock:
            is_new = k not in self._peers
            self._peers[k] = {"ip":ip, "port": port, "last_seen": time.time()}
        if is_new:
            log.info(f"Registered   {key}  (total peers: {self.count()})")
        else:
            log.debug(f"Reregistered    {key}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--host")
    p.add_argument("--port")
    p.add_argument("--ttl")
    p.add_argument("--verbose", action="store_true")
    args = p.parse_args()
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    PEER_TTL = args.ttl
    