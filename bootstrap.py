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
EVC_INT = 15


logging.basicConfig(
    format="%(asctime)s  %(levelname)-8s %(message)s",
    datefmt="%H:%M:%S",
    level=logging.INFO,
)
log = logging.getLogger("bootstrap")


class BootPeerReg:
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


def handle_message(msg, client_ip, registry: BootPeerReg):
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

    elif msg_t == "GET_PEERS":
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
    client_ip = addr[0]
    client_desc = f"{addr[0]}:{addr[1]}"
    try:
        conn.settimeout(10)  #prevent peers blocking thread if stalled

        raw = b""
        while True:
            chunk = conn.recv(BUF_SIZE)
            if not chunk:
                break
            raw += chunk
            # newline terminated so we know when full msg
            if b"\n" in raw:
                break

        if not raw.strip():
            log.warning(f"Empty message from {client_desc}")
            return


        try:
            msg = json.loads(raw.strip())
        except json.JSONDecodeError as e:
            log.warning(f"Bad JSON from {client_desc}: {e}")
            response = {"status": "error", "message": "Malformed JSON"}
            conn.sendall((json.dumps(response) + "\n").encode())
            return

        log.debug(f"<- {client_desc}  {msg}")

        response = handle_message(msg, client_ip, registry)

        log.debug(f"-> {client_desc}  {response}")
        conn.sendall((json.dumps(response) + "\n").encode())

    except socket.timeout:
        log.warning(f"Timeout reading from {client_desc}")
    except Exception as e:
        log.error(f"Error handling {client_desc}: {e}")
    finally:
        conn.close()


def eviction_loop(registry, stop_event):
    log.info(f"Eviction thread started (interval={EVC_INT}s, TTL={PEER_TTL}s)")
    while not stop_event.wait(EVC_INT):
        evicted = registry.evict()
        if evicted:
            log.info(f"Eviction: removed {evicted} stale peer(s). Active: {registry.count()}")


def run_server(host, port):
    registry = BootPeerReg()
    stop_event = threading.Event()

    # Start the background eviction thread
    cleaner = threading.Thread(
        target=eviction_loop, args=(registry, stop_event), daemon=True, name="evict"
    )
    cleaner.start()

    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((host, port))
    server_sock.listen(50)

    log.info(f"Bootstrap server listening on {host}:{port}")

    try:
        while True:
            try:
                conn, addr = server_sock.accept()
            except OSError:
                break  # sigint probs

            t = threading.Thread(
                target=handle_client,
                args=(conn, addr, registry),
                daemon=True,
                name=f"peer-{addr[0]}:{addr[1]}",
            )
            t.start()

    except KeyboardInterrupt:
        log.info("\nShutting down bootstrap server")
    finally:
        stop_event.set()
        server_sock.close()
        log.info("Bootstrap server stopped.")

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--host", default=DEFAULT_HOST)
    p.add_argument("--port",type=int, default=DEFAULT_PORT)
    p.add_argument("--ttl",type=int, default=PEER_TTL)
    p.add_argument("--verbose", action="store_true")
    args = p.parse_args()
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    PEER_TTL = args.ttl
    run_server(args.host, args.port)