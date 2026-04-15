import json
import logging
import socket
import threading
import time
import hashlib
from typing import Optional, Callable

from file_manager import FileManager

log = logging.getLogger("server")

BUF_SIZE = 2**16   # 64 KB 
RECV_TIMEOUT  = 15 
MAX_MSG_BYTES = 1 * 1024 * 1024  # 1 MB 




def _handle_ping(msg, ctx):
    """Handle a ``PING`` message.

    :param msg: Decoded message dict (unused beyond type dispatch).
    :type msg: dict
    :param ctx: Request context dict (unused for ping).
    :type ctx: dict
    :returns: ``{"status": "ok", "message": "pong", "ts": <timestamp>}``
    :rtype: dict
    """
    return {"status": "ok", "message": "pong", "ts": time.time()}


def _handle_announce(msg, ctx):
    """Handle an ``ANNOUNCE`` message, registering the sender as a verified peer.

    :param msg: Decoded message dict.  Expected keys: ``"port"`` (required),
        ``"ip"`` (optional; falls back to the connection's source IP).
    :type msg: dict
    :param ctx: Request context dict with keys ``"client_ip"`` and
        ``"registry"``.
    :type ctx: dict
    :returns: Success response including the current peer count, or an error
        response if ``"port"`` is missing or invalid.
    :rtype: dict
    """
    registry = ctx["registry"]
    ip = msg.get("ip") or ctx["client_ip"]
    port = msg.get("port")
    if not isinstance(port, int) or not (1 <= port <= 65535):
        return {"status": "error", "message": "Invalid or missing 'port'"}
    is_new = registry.add(ip, port, verified=True)
    log.info(f"ANNOUNCE from {ip}:{port}  (new={is_new})")
    return {
        "status": "ok",
        "message": "Noted.",
        "known_peers": registry.count(),
    }


def _handle_search(msg, ctx):
    """Handle a ``SEARCH`` message, querying the local file index.

    :param msg: Decoded message dict.  Expected key: ``"query"`` (required).
    :type msg: dict
    :param ctx: Request context dict with key ``"file_manager"``.
    :type ctx: dict
    :returns: Response containing the query string and a list of matching
        file metadata dicts, or an error if ``"query"`` is missing.
    :rtype: dict
    """
    query = msg.get("query", "").strip()
    if not query:
        return {"status": "error", "message": "Missing 'query' field"}

    file_manager = ctx["file_manager"]
    results = file_manager.search(query)
    log.info(f"SEARCH '{query}' -> {len(results)} result(s)")
    return {
        "status": "ok",
        "query": query,
        "results": results,
    }


def _handle_list_files(msg, ctx):
    """Handle a ``LIST_FILES`` message, returning all shared file metadata.

    :param msg: Decoded message dict (no additional fields required).
    :type msg: dict
    :param ctx: Request context dict with key ``"file_manager"``.
    :type ctx: dict
    :returns: Response containing a list of public file metadata dicts.
    :rtype: dict
    """
    file_manager = ctx["file_manager"]
    files = file_manager.list_files()
    log.info(f"LIST_FILES -> {len(files)} file(s)")
    return {"status": "ok", "files": files}


def _handle_request_chunk(msg, ctx):
    """Handle a ``REQUEST_CHUNK`` message, serving raw chunk bytes as hex.

    :param msg: Decoded message dict.  Expected keys: ``"file_hash"``
        (SHA256 hex digest) and ``"chunk_index"`` (non-negative int).
    :type msg: dict
    :param ctx: Request context dict with key ``"file_manager"``.
    :type ctx: dict
    :returns: Response containing the hex-encoded chunk data and its
        SHA256 hash, or an error if the fields are invalid or the chunk
        is not available.
    :rtype: dict
    """
    file_hash = msg.get("file_hash", "").strip()
    chunk_index = msg.get("chunk_index")

    if not file_hash:
        return {"status": "error", "message": "Missing 'file_hash'"}
    if not isinstance(chunk_index, int) or chunk_index < 0:
        return {"status": "error", "message": "Invalid 'chunk_index'"}

    file_manager = ctx["file_manager"]
    chunk_data = file_manager.get_chunk(file_hash, chunk_index)

    if chunk_data is None:
        log.warning(f"REQUEST_CHUNK: {file_hash[:12]}… chunk {chunk_index} - not found")
        return {
            "status":  "error",
            "message": f"Chunk {chunk_index} of file {file_hash} not available",
        }

    chunk_hash = hashlib.sha256(chunk_data).hexdigest()
    log.info(
        f"REQUEST_CHUNK: {file_hash[:12]}… chunk {chunk_index} "
        f"({len(chunk_data):,} bytes) -> ok"
    )
    return {
        "status":      "ok",
        "file_hash":   file_hash,
        "chunk_index": chunk_index,
        "chunk_hash":  chunk_hash,
        "data":        chunk_data.hex(),   # hex string
    }



HANDLERS = {
    "PING": _handle_ping,
    "ANNOUNCE":  _handle_announce,
    "SEARCH":  _handle_search,
    "LIST_FILES":  _handle_list_files,
    "REQUEST_CHUNK": _handle_request_chunk,
}


def dispatch(msg, client_ip, registry, file_manager):
    """Invoke a handler for *msg*, returning its response dict.

    :param msg: Decoded message dict.  Must contain a ``"type"`` key.
    :type msg: dict
    :param client_ip: Source IP of the connection, passed to handlers via
        the context dict.
    :type client_ip: str
    :param registry: Shared peer registry instance.
    :type registry: PeerRegistry
    :param file_manager: file manager instance.
    :type file_manager: FileManager
    :returns: Handler response dict, always containing a ``"status"`` key.
        Returns an error dict if the message type is unknown.
    :rtype: dict
    """
    msg_type = msg.get("type", "").upper()
    handler  = HANDLERS.get(msg_type)
    if not handler:
        known = ", ".join(HANDLERS.keys())
        return {
            "status":  "error",
            "message": f"Unknown message type '{msg_type}'. Known: {known}",
        }
    ctx = {
        "client_ip":    client_ip,
        "registry":     registry,
        "file_manager": file_manager,
    }
    return handler(msg, ctx)



def _handle_connection(conn, addr, registry, file_manager):
    """Read one message from *conn*, dispatch it, and send the response.

    :param conn: client socket.
    :type conn: socket.socket
    :param addr: ``(host, port)`` tuple.
    :type addr: tuple
    :param registry: Shared peer registry instance.
    :type registry: PeerRegistry
    :param file_manager: file manager instance.
    :type file_manager: FileManager
    """
    client_ip   = addr[0]
    client_desc = f"{addr[0]}:{addr[1]}"
    log.info(f"[thread] connection accepted from {client_desc}")

    try:
        conn.settimeout(RECV_TIMEOUT)
        raw = b""

        while True:
            chunk = conn.recv(BUF_SIZE)
            if not chunk:
                break
            raw += chunk
            if len(raw) > MAX_MSG_BYTES:
                log.warning(f"Oversized message from {client_desc}, dropping")
                conn.sendall(_encode({"status": "error", "message": "Message too large"}))
                return
            if b"\n" in raw:
                break

        raw = raw.strip()
        if not raw:
            log.debug(f"Empty message from {client_desc}")
            return

        try:
            msg = json.loads(raw)
        except json.JSONDecodeError as e:
            log.warning(f"Bad JSON from {client_desc}: {e}")
            conn.sendall(_encode({"status": "error", "message": "Malformed JSON"}))
            return

        log.info(f"<- {client_desc}  type={msg.get('type', '?')}")

        response = dispatch(msg, client_ip, registry, file_manager)
        conn.settimeout(None)  # no timeout on send - chunk responses can be large
        conn.sendall(_encode(response))
        log.info(f"-> {client_desc}  status={response.get('status')}")

    except socket.timeout:
        log.warning(f"Recv timeout from {client_desc}")
    except BrokenPipeError:
        log.debug(f"Broken pipe: {client_desc} disconnected early")
    except Exception as e:
        log.error(f"Unhandled error for {client_desc}: {e}", exc_info=True)
        try:
            conn.sendall(_encode({"status": "error", "message": "Internal server error"}))
        except Exception:
            pass
    finally:
        conn.close()


def _encode(obj):
    """Serialise *obj* to a JSON byte string.

    :param obj: Object to serialise.
    :type obj: dict
    :returns: JSON bytes ending with ``\\n``.
    :rtype: bytes
    """
    return (json.dumps(obj) + "\n").encode()



class PeerServer:
    """Server that accepts peer connections and dispatches their messages.
    """

    def __init__(
        self,
        port,
        registry,
        file_manager = None,
        host= "0.0.0.0"
    ):
        """Initialise the server without starting it.

        :param port: Port to listen on.
        :type port: int
        :param registry: Shared peer registry passed to every handler.
        :type registry: PeerRegistry
        :param file_manager: File manager passed to every handler.
        :type file_manager: FileManager or None
        :param host: Address to bind to.
        :type host: str
        """
        self.host = host
        self.port = port
        self.registry = registry
        self.file_manager = file_manager or FileManager()
        self._sock: Optional[socket.socket] = None
        self._thread: Optional[threading.Thread] = None
        self._running = False

    def start(self):
        """Start the listener in a background thread. Returns immediately."""
        if self._running:
            log.warning("Server already running")
            return

        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, self.port))
        self._sock.listen(50)
        self._running = True

        self._thread = threading.Thread(
            target=self._accept_loop, daemon=True, name="peer-server"
        )
        self._thread.start()
        log.info(f"Peer server listening on {self.host}:{self.port}")

    def stop(self):
        """Signal the listener to stop and close the socket."""
        self._running = False
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
        log.info("Peer server stopped")

    @property
    def running(self):
        """Whether the server accept loop is currently active.

        :rtype: bool
        """
        return self._running

    def _accept_loop(self):
        """Accept incoming connections in a loop until the socket is closed.
        """
        while self._running:
            try:
                conn, addr = self._sock.accept()
            except OSError:
                break   # socket closed

            t = threading.Thread(
                target=_handle_connection,
                args=(conn, addr, self.registry, self.file_manager),
                daemon=True,
                name=f"conn-{addr[0]}:{addr[1]}",
            )
            t.start()

#tessts
if __name__ == "__main__":
    import sys
    logging.basicConfig(
        format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
        datefmt="%H:%M:%S",
        level=logging.DEBUG,
    )
    #smokk testss
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 5001

    from peer_registry import PeerRegistry
    registry = PeerRegistry(persist_path=None)  
    server = PeerServer(port=port, registry=registry)
    server.start()

    print(f"\npeer server running on port {port}.")
    print(f'  echo \'{{"type":"PING"}}\' | nc localhost {port}')
    print(f'  echo \'{{"type":"SEARCH","query":"test"}}\' | nc localhost {port}')

    try:
        threading.Event().wait()  
    except KeyboardInterrupt:
        server.stop()