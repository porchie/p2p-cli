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
        key = f"{ip}:{port}"
        with self._lock:
            is_new = key not in self._peers
            self._peers[key] = {"ip":ip, "port": port, "last_seen": time.time()}
        if is_new:
            log.info(f"Registered   {key}  (total peers: {self.count()})")
        else:
            log.debug(f"Reregistered    {key}")


    def get(self, x_ip=None, x_port=None):
        with self._lock:
            return [{"ip": peer["ip"], "port": peer["port"]}
                for peer in self._peers.values()
                if not (peer["ip"] == x_ip and peer["port"] == x_port)]
        
    
    def evict(self):
        cutoff = time.time() - PEER_TTL
        evicted = []
        with self._lock:
            for key, peer in list(self._peers.items()):
                if peer["last_seen"] < cutoff:
                    evicted.append(key)
                    del self._peers[key]
        for key in evicted:
            log.info(f"Evicted  {key}  (TTL expired)")
        return len(evicted)

    
    def count(self):
        with self._lock:
            return len(self._peers)


def handle_message(msg, client_ip, registry: PeerReg):
    msg_t = msg.get("type","").upper()
    
    if msg_t == "REGISTER":
        port = msg.get("port")
        if not isinstance(port, int) or not (1 <= port <= 65535):
            return {"status": "error", "message": "Invalid or missing 'port' field"}
        ip = msg.get("ip", client_ip)
        registry.register(ip, port)
        return {
            "status": "ok",
            "message": f"Registered as {ip}:{port}. Reregister within {PEER_TTL}s.",
            "ttl": PEER_TTL,
        }

    elif msg_t == "GET_PEER":
        port = msg.get("port")
        peers = registry.get(client_ip, port)
        return {
            "status":"ok",
            "peers": peers,
            "count": len(peers)
        }
    elif msg_t == "PING":
        return {"status": "ok", "message": "pong"}
    else:
        return {
            "status": "error",
            "message": f"Unknown type '{msg_t}'."
        }


def handle_client(conn, addr, registry):
    #make a thread for each client connecting, read 1 json msg, return 1 json msg, kill
    return 0;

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
    