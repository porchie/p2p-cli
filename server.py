"""
server.py — Peer Server (Incoming Connection Handler)

Every peer runs this alongside the CLI. It listens on a TCP port and
handles requests from other peers:

    PING          — health check / keep-alive
    ANNOUNCE      — another peer telling us it exists
    SEARCH        — query our local file index
    REQUEST_CHUNK — send a specific chunk of a file
    LIST_FILES    — dump our full file index

Wire protocol: one newline-terminated JSON object per message, one
response per connection. Keep-alive / multiplexed sessions are NOT used
(one request -> one response -> close). Simple and stateless.

Usage:
    from server import PeerServer
    srv = PeerServer(host="0.0.0.0", port=5001, registry=registry, file_manager=fm)
    srv.start()   # non-blocking — spawns listener thread
    ...
    srv.stop()
"""

import json
import logging
import socket
import threading
import time
import hashlib
from typing import Optional, Callable

log = logging.getLogger("server")

BUF_SIZE = 2**16   # 64 KB 
RECV_TIMEOUT  = 15 
MAX_MSG_BYTES = 1 * 1024 * 1024  # 1 MB 


class _FileManagerStub:
    """
    Placeholder so server.py is fully runnable before file_manager.py exists.
    Each method logs a clear TODO and returns a safe empty value.
    """

    def search(self, query: str) -> list[dict]:
        log.warning("TODO: file_manager.search() not yet implemented")
        return []

    def get_chunk(self, file_hash: str, chunk_index: int) -> Optional[bytes]:
        log.warning("TODO: file_manager.get_chunk() not yet implemented")
        return None

    def list_files(self) -> list[dict]:
        log.warning("TODO: file_manager.list_files() not yet implemented")
        return []

    def chunk_count(self, file_hash: str) -> Optional[int]:
        log.warning("TODO: file_manager.chunk_count() not yet implemented")
        return None


def _handle_ping(msg, ctx):
    return {"status": "ok", "message": "pong", "ts": time.time()}


def _handle_announce(msg, ctx):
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
    file_manager = ctx["file_manager"]
    files = file_manager.list_files()
    log.info(f"LIST_FILES -> {len(files)} file(s)")
    return {"status": "ok", "files": files}


def _handle_request_chunk(msg, ctx):
    file_hash = msg.get("file_hash", "").strip()
    chunk_index = msg.get("chunk_index")

    if not file_hash:
        return {"status": "error", "message": "Missing 'file_hash'"}
    if not isinstance(chunk_index, int) or chunk_index < 0:
        return {"status": "error", "message": "Invalid 'chunk_index'"}

    file_manager = ctx["file_manager"]
    chunk_data = file_manager.get_chunk(file_hash, chunk_index)

    if chunk_data is None:
        log.warning(f"REQUEST_CHUNK: {file_hash[:12]}… chunk {chunk_index} — not found")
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


def dispatch(msg, client_ip, registry, file_manager) :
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
    client_ip   = addr[0]
    client_desc = f"{addr[0]}:{addr[1]}"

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

        log.debug(f"<- {client_desc}  type={msg.get('type', '?')}")

        response = dispatch(msg, client_ip, registry, file_manager)
        conn.sendall(_encode(response))
        log.debug(f"-> {client_desc}  status={response.get('status')}")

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
    return (json.dumps(obj) + "\n").encode()



class PeerServer:
    def __init__(
        self,
        port,
        registry,
        file_manager = None,
        host= "0.0.0.0"
    ):
        self.host = host
        self.port = port
        self.registry = registry
        self.file_manager = file_manager or _FileManagerStub()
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
        return self._running

    def _accept_loop(self):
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
    server   = PeerServer(port=port, registry=registry)
    server.start()

    print(f"\npeer server running on port {port}. cmds r:")
    print(f'  echo \'{{"type":"PING"}}\' | nc localhost {port}')
    print(f'  echo \'{{"type":"SEARCH","query":"test"}}\' | nc localhost {port}')

    try:
        threading.Event().wait()   # block main thread forever
    except KeyboardInterrupt:
        server.stop()