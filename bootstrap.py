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
    """Thread-safe in-memory registry of active bootstrap peers.

    Each entry stores the peer's IP, port, and the timestamp of its most
    recent registration.  Entries older than :data:`PEER_TTL` seconds are
    considered stale and removed by :meth:`evict`.
    """

    def __init__(self):
        self._peers = {}
        self._lock = threading.Lock()


    def register(self, ip, port):
        """Add or refresh a peer entry.

        :param ip: Routable IP address of the peer.
        :type ip: str
        :param port: Listening port of the peer.
        :type port: int
        """
        key = f"{ip}:{port}"
        with self._lock:
            is_new = key not in self._peers
            self._peers[key] = {"ip":ip, "port": port, "last_seen": time.time()}
        if is_new:
            log.info(f"Registered   {key}  (total peers: {self.count()})")
        else:
            log.debug(f"Reregistered    {key}")


    def get(self, x_ip=None, x_port=None):
        """Return a snapshot of all known peers, optionally excluding one.

        :param x_ip: IP address to exclude from the results, or ``None``
            to include everyone.
        :type x_ip: str, optional
        :param x_port: Port to exclude (paired with *x_ip*), or ``None``.
        :type x_port: int, optional
        :returns: List of ``{"ip": str, "port": int}`` dicts.
        :rtype: list[dict]
        """
        with self._lock:
            return [{"ip": peer["ip"], "port": peer["port"]}
                for peer in self._peers.values()
                if not (peer["ip"] == x_ip and peer["port"] == x_port)]
        
    
    def evict(self):
        """Remove all peers whose ``last_seen`` timestamp has expired.

        A peer is considered stale when ``time.time() - last_seen > PEER_TTL``.
        This method is called periodically by :func:`eviction_loop`.

        :returns: The number of peers that were removed.
        :rtype: int
        """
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
        """Return the number of currently registered peers.

        :returns: Active peer count.
        :rtype: int
        """
        with self._lock:
            return len(self._peers)


def handle_message(msg, client_ip, registry: BootPeerReg):
    """Dispatch an incoming message to the appropriate handler.

    Supported message types (case-insensitive):

    * ``REGISTER`` - register or refresh a peer.
    * ``GET_PEERS`` - retrieve the list of known peers.
    * ``PING``      - liveness check; always responds with ``"pong"``.

    :param msg: Decoded JSON message from the peer.
    :type msg: dict
    :param client_ip: Source IP address of the TCP connection (used as a
        fallback when the message does not include an explicit ``"ip"`` field).
    :type client_ip: str
    :param registry: The shared peer registry instance.
    :type registry: BootPeerReg
    :returns: A response dict that will be JSON-serialised and sent back to
        the peer.  Always contains at least a ``"status"`` key
        (``"ok"`` or ``"error"``).
    :rtype: dict
    """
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
    """Read one JSON message from *conn*, process it, and write the response.
 
    Each peer connection is handled in its own thread spawned by
    :func:`run_server`.  The connection is always closed regardless of success or failure.
 
    :param conn: Accepted client socket.
    :type conn: socket.socket
    :param addr: ``(host, port)`` tuple returned by ``accept()``.
    :type addr: tuple
    :param registry: The shared peer registry instance.
    :type registry: BootPeerReg
    """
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
    """Periodically evict stale peers from *registry*.
 
    Runs in a dedicated daemon thread.  Sleeps for :data:`EVC_INT` seconds
    between eviction passes, waking early if *stop_event* is set (e.g. on
    server shutdown).
 
    :param registry: The shared peer registry to clean up.
    :type registry: BootPeerReg
    :param stop_event: Setting this event causes the loop to exit gracefully.
    :type stop_event: threading.Event
    """
    log.info(f"Eviction thread started (interval={EVC_INT}s, TTL={PEER_TTL}s)")
    while not stop_event.wait(EVC_INT):
        evicted = registry.evict()
        if evicted:
            log.info(f"Eviction: removed {evicted} stale peer(s). Active: {registry.count()}")
 
 
def run_server(host, port):
    """Start the bootstrap server and block until interrupted.

    :param host: Address to bind to.
    :type host: str
    :param port: TCP port to listen on.
    :type port: int
    """
    registry = BootPeerReg()
    stop_event = threading.Event()
 
    # ##start the background eviction thread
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
                break  # sigint
 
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