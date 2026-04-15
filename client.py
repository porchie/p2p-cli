import hashlib
import json
import logging
import socket
import threading
import time
import sys
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Optional

log = logging.getLogger("client")


CONNECT_TIMEOUT = 5   
RECV_TIMEOUT = 30   # seconds to wait for a response (chunks can be large)
BUFFER_SIZE = 65536
MAX_MSG_BYTES = 4 * 1024 * 1024   #4 MB
SEARCH_WORKERS = 10   # parallel search threads
DOWNLOAD_WORKERS = 4    # parallel chunkfetch threads
MAX_CHUNK_RETRIES = 3   # how many peers to try before giving up on a chunk

class ChunkError(Exception):
    """Raised when a chunk cannot be fetched or fails its integrity check."""


def _fmt_size(n):
    """Format a byte count as a human-readable string.

    :param n: Size in bytes.
    :type n: int
    :returns: Formatted string.
    :rtype: str
    """
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def _safe_path(path):
    """Return a non-colliding file path by appending a counter if needed.

    :param path: Desired destination path.
    :type path: str
    :returns: A path that does not currently exist on disk.
    :rtype: str
    """
    if not os.path.exists(path):
        return path
    base, ext = os.path.splitext(path)
    counter = 1
    while True:
        candidate = f"{base} ({counter}){ext}"
        if not os.path.exists(candidate):
            return candidate
        counter += 1

def send_message(host, port, msg, timeout=RECV_TIMEOUT):
    """Send a newline delimited JSON message to a peer and return the response.

    :param host: Target hostname or IP address.
    :type host: str
    :param port: Target TCP port.
    :type port: int
    :param msg: Message dict to serialise and send.
    :type msg: dict
    :param timeout: Seconds to wait for the full response.
    :type timeout: int or float
    :returns: Decoded JSON response from the peer.
    :rtype: dict
    :raises ConnectionError: If the TCP connection cannot be established.
    :raises TimeoutError: If the peer does not respond within *timeout* seconds.
    :raises ValueError: If the response exceeds :data:`MAX_MSG_BYTES`, is
        empty, or cannot be decoded as JSON.
    """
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
    """Client for the bootstrap server.
    """
    
    def __init__(self, host, port, my_port, my_ip=None):
        """Initialise a bootstrap client.

        :param host: Hostname or IP of the bootstrap server.
        :type host: str
        :param port: Port of the bootstrap server.
        :type port: int
        :param my_port: Listening port of this peer.
        :type my_port: int
        :param my_ip: Explicit IP to advertise to the bootstrap server, or
            ``None`` to let the server infer it from the connection.
        :type my_ip: str or None
        """
        self.host = host
        self.port = port
        self.my_port = my_port
        self.my_ip = my_ip   # if wanna advertise a specific ip to boot


    def register(self):
        """Register this peer with the bootstrap server.

        :returns: ``True`` if the server acknowledged the registration,
            ``False`` otherwise.
        :rtype: bool
        """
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
        """Fetch the list of known peers from the bootstrap server.

        :returns: List of ``{"ip": str, "port": int}`` dicts, or an
            empty list on failure.
        :rtype: list[dict]
        """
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

class SearchResult:
    """Value object representing a single file result from a peer search."""

    def __init__(self, ip, port, metadata):
        """Construct a search result.

        :param ip: IP address of the peer that owns the file.
        :type ip: str
        :param port: Port of the peer that owns the file.
        :type port: int
        :param metadata: File metadata dict as returned by the peer.
        :type metadata: dict
        """
        self.ip = ip
        self.port = port
        self.name = metadata.get("name", "unknown")
        self.file_hash = metadata.get("hash", "")
        self.size = metadata.get("size", 0)
        self.chunk_count = metadata.get("chunk_count", 0)
        self.chunk_size = metadata.get("chunk_size", 0)

    
    def __repr__(self):
        size_str = _fmt_size(self.size)
        return (f"SearchResult({self.name!r}, {size_str}, "
                f"{self.chunk_count} chunks, peer={self.ip}:{self.port})")
    

class DownloadProgress:
    """Progress tracker for a chunked file download.

    Intended purely for CLI display clarity.
    """

    def __init__(self, total_chunks, file_name):
        """Initialise progress for a new download.

        :param total_chunks: Total number of chunks that must be fetched.
        :type total_chunks: int
        :param file_name: Display name of the file being downloaded.
        :type file_name: str
        """
        self.total_chunks = total_chunks
        self.file_name = file_name
        self.done_chunks = 0
        self.failed_chunks = 0
        self._lock = threading.Lock()


    def record_success(self):
        """Increment the count of successfully fetched chunks."""
        with self._lock:
            self.done_chunks += 1
    

    def record_failure(self):
        """Increment the count of chunks that could not be retrieved."""
        with self._lock:
            self.failed_chunks += 1

    
    @property
    def percent(self):
        """Completion percentage as a float between 0.0 and 100.0.

        :rtype: float
        """
        with self._lock:
            if self.total_chunks == 0:
                return 0.0
            return self.done_chunks / self.total_chunks * 100
        

    def __str__(self):
        return (f"{self.file_name}: "
                f"{self.done_chunks}/{self.total_chunks} chunks "
                f"({self.percent:.1f}%)"
                + (f"  [{self.failed_chunks} failed]" if self.failed_chunks else ""))


def _search_one_peer(ip, port, query):
    """Send a ``SEARCH`` request to a single peer and return its results.

    :param ip: Peer IP address.
    :type ip: str
    :param port: Peer port.
    :type port: int
    :param query: Search query string.
    :type query: str
    :returns: List of :class:`SearchResult` objects from this peer, or an
        empty list if the peer is unreachable or returns an error.
    :rtype: list[SearchResult]
    """
    try:
        resp = send_message(ip, port, {"type": "SEARCH", "query": query}, timeout=10)
        if resp.get("status") == "ok":
            results = resp.get("results", [])
            log.debug(f"    {ip}:{port} -> {len(results)} result(s)")
            return [SearchResult(ip, port, r) for r in results]
        else:
            log.debug(f"    {ip}:{port} search error: {resp.get('message')}")
            return []
    except (ConnectionError, TimeoutError, ValueError) as e:
        log.debug(f"    {ip}:{port} unreachable: {e}")
        return []
    

def _fetch_chunk(ip, port, file_hash, chunk_idx):
    """Request a single chunk from a peer and verify its integrity.

    :param ip: Peer IP address.
    :type ip: str
    :param port: Peer port.
    :type port: int
    :param file_hash: SHA256 hex digest of the file
    :type file_hash: str
    :param chunk_idx: 0 based index of the chunk to fetch.
    :type chunk_idx: int
    :returns: Raw bytes of the chunk.
    :rtype: bytes
    :raises ChunkError: If the network request fails, the peer refuses the
        chunk, the payload cannot be decoded, or the SHA256 integrity
        check fails.
    """
    msg = {
        "type":        "REQUEST_CHUNK",
        "file_hash":   file_hash,
        "chunk_index": chunk_idx,
    }
    try:
        resp = send_message(ip, port, msg, timeout=RECV_TIMEOUT)
    except (ConnectionError, TimeoutError, ValueError) as e:
        raise ChunkError(f"Network error fetching chunk {chunk_idx} from {ip}:{port}: {e}") from e
    
    if resp.get("status") != "ok":
        raise ChunkError(
            f"Peer {ip}:{port} refused chunk {chunk_idx}: {resp.get('message')}"
        )
    hex_data = resp.get("data", "")
    try:
        data = bytes.fromhex(hex_data)
    except ValueError as e:
        raise ChunkError(f"Chunk {chunk_idx} hex decode failed: {e}") from e
    expected_hash = resp.get("chunk_hash", "")
    actual_hash   = hashlib.sha256(data).hexdigest()
    if expected_hash and actual_hash != expected_hash:
        raise ChunkError(
            f"Chunk {chunk_idx} integrity check FAILED "
            f"(expected {expected_hash[:12]}, got {actual_hash[:12]})"
        )
    return data


class PeerClient:
    """P2P client: search, download, announce, and heartbeat."""

    def __init__(
        self,
        bootstrap_host, bootstrap_port, my_port, registry,
        file_manager= None,
        my_ip = None,
        progress_callback = None,
    ):
        """Initialise the peer client.

        :param bootstrap_host: Hostname or IP of the bootstrap server.
        :type bootstrap_host: str
        :param bootstrap_port: Port of the bootstrap server.
        :type bootstrap_port: int
        :param my_port: TCP port this peer is listening on.
        :type my_port: int
        :param registry: Shared peer registry instance.
        :type registry: PeerRegistry
        :param file_manager: File Manager used to save downloads.
        :type file_manager: FileManager or None
        :param my_ip: Explicit IP to advertise, or ``None`` to let the
            bootstrap server infer it.
        :type my_ip: str or None
        :param progress_callback: Callable to track chunk download progress.
        :type progress_callback: callable or None
        """
        self.registry = registry
        self.file_mgr = file_manager
        self.my_port = my_port
        self.progress_callback = progress_callback

        self._bootstrap = BootClient(
            host=bootstrap_host,
            port=bootstrap_port,
            my_port=my_port,
            my_ip=my_ip,
        )
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._heartbeat_stop = threading.Event()
    
    def register_with_bootstrap(self):
        """Register with the bootstrap server and seed registry.

        :returns: ``True`` if registration was acknowledged, ``False`` if the
            bootstrap server was unreachable.
        :rtype: bool
        """
        ok = self._bootstrap.register()
        peers = self._bootstrap.get_peers()
        if peers:
            new = self.registry.add_many(peers)
            log.info(f"Seeded registry with {len(peers)} peer(s) ({new} new)")
        return ok
    

    def start_heartbeat(self, interval=30):
        """Start a background thread that reregisters with the bootstrap periodically.

        :param interval: Seconds between re-registration attempts.
        :type interval: int
        """
        if self._heartbeat_thread and self._heartbeat_thread.is_alive():
            return
        self._heartbeat_stop.clear()
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            args=(interval,),
            daemon=True,
            name="heartbeat",
        )
        self._heartbeat_thread.start()
        log.info(f"Heartbeat started ({interval}s)")

    
    def stop_heartbeat(self):
        """Signal the heartbeat thread to stop"""
        self._heartbeat_stop.set()


    def _heartbeat_loop(self, interval):
        """Reregister and refresh peers on each tick.

        :param interval: Seconds to sleep between iterations.
        :type interval: int
        """
        while not self._heartbeat_stop.wait(interval):
            self._bootstrap.register()
            peers = self._bootstrap.get_peers()
            if peers:
                self.registry.add_many(peers)

    def _announce_one(self, peer, msg):
        """Send an ``ANNOUNCE`` message to a single peer and update its registry status.

        :param peer: ip and port of peer.
        :type peer: dict
        :param msg: The announce message to send.
        :type msg: dict
        :returns: ``True`` if the peer responded with ``"ok"``, ``False``
            otherwise.
        :rtype: bool
        """
        try:
            resp = send_message(peer["ip"], peer["port"], msg, timeout=5)
            if resp.get("status") == "ok":
                self.registry.mark_verified(peer["ip"], peer["port"])
                return True
            return False
        except (ConnectionError, TimeoutError, ValueError):
            self.registry.mark_failed(peer["ip"], peer["port"])
            return False


    def announce_to_peers(self):
        """Broadcast an ``ANNOUNCE`` message to all known peers in parallel.

        :returns: Dict with ``"ok"`` and ``"failed"`` counts.
        :rtype: dict
        """
        peers = self.registry.get_all()
        if not peers:
            log.info("No peers to announce to yet")
            return {"ok": 0, "failed": 0}

        msg = {"type": "ANNOUNCE", "port": self.my_port}
        ok = failed = 0

        with ThreadPoolExecutor(
            max_workers=SEARCH_WORKERS,
            thread_name_prefix="announce"
        ) as ex:
            futures = {ex.submit(self._announce_one, p, msg): p for p in peers}
            for future in as_completed(futures):
                if future.result():
                    ok += 1
                else:
                    failed += 1

        log.info(f"Announce complete: {ok} ok, {failed} unreachable")
        return {"ok": ok, "failed": failed}
    

    def search(self, query, peers=None):
        """Search all known peers for files matching *query*.

        :param query: Search string to broadcast.
        :type query: str
        :param peers: Explicit list of peer dicts to query, or ``None`` to
            use all peers in the registry.
        :type peers: list[dict] or None
        :returns: Deduped, name-sorted list of :class:`SearchResult`
            objects.
        :rtype: list[SearchResult]
        """
        if peers is None:
            peers = self.registry.get_all()

        if not peers:
            log.warning("Search: no peers known yet")
            return []

        log.info(f"Searching {len(peers)} peer(s) for '{query}'")
        all_results: list[SearchResult] = []

        with ThreadPoolExecutor(max_workers=SEARCH_WORKERS,
                                thread_name_prefix="search") as ex:
            futures = {
                ex.submit(_search_one_peer, p["ip"], p["port"], query): p
                for p in peers
            }
            for future in as_completed(futures):
                results = future.result()
                all_results.extend(results)
                peer = futures[future]
                if results:
                    self.registry.mark_verified(peer["ip"], peer["port"])

        #deduper
        seen = set()
        unique = []
        for r in all_results:
            key = (r.file_hash, r.ip, r.port)
            if key not in seen:
                seen.add(key)
                unique.append(r)
        unique.sort(key=lambda r: r.name.lower())
        log.info(f"Search '{query}' -> {len(unique)} unique result(s)")
        return unique

    def _fetch_with_fallback(self, idx, peer_pool,
    result, chunks, lock, progress):
        """Fetch chunk *idx* trying each peer in *peer_pool* up to :data:`MAX_CHUNK_RETRIES` times.

        :param idx: 0 based chunk index to fetch.
        :type idx: int
        :param peer_pool: Ordered list of ``(ip, port)`` tuples to try.
        :type peer_pool: list[tuple]
        :param result: The :class:`SearchResult` describing the file.
        :type result: SearchResult
        :param chunks: Shared dict mapping chunk index to raw bytes.
        :type chunks: dict
        :param lock: Lock protecting *chunks*.
        :type lock: threading.Lock
        :param progress: Progress tracker to update on success or failure.
        :type progress: DownloadProgress
        :returns: ``True`` if the chunk was fetched successfully, ``False``
            if all peers and retries were exhausted.
        :rtype: bool
        """
        for ip, port in peer_pool:
            for attempt in range(MAX_CHUNK_RETRIES):
                try:
                    data = _fetch_chunk(ip, port, result.file_hash, idx)
                    with lock:
                        chunks[idx] = data
                    progress.record_success()
                    if self.progress_callback:
                        self.progress_callback(progress)
                    return True
                except ChunkError as e:
                    log.warning(
                        f"  Chunk {idx} attempt {attempt+1} from "
                        f"{ip}:{port} failed: {e}"
                    )
        progress.record_failure()
        log.error(f"  Chunk {idx} could not be retrieved from any peer")
        return False
    
    def download(self, result, dest_dir, extra_peers):
        """Download a file described by *result*, fetching chunks in parallel.

        :param result: Search result describing the file to download.
        :type result: SearchResult
        :param dest_dir: Directory to save the file to.
        :type dest_dir: str
        :param extra_peers: Additional peers that hold the same file
        :type extra_peers: list[dict]
        :returns: Absolute path to the saved file, or ``None`` if the
            download failed.
        :rtype: str or None
        """
        if result.chunk_count == 0:
            log.error("Download: chunk_count is 0 - metadata is probably wrong")
            return None

        peer_pool = [(result.ip, result.port)]
        if extra_peers:
            for p in extra_peers:
                candidate = (p["ip"], p["port"])
                if candidate not in peer_pool:
                    peer_pool.append(candidate)
        log.info(
            f"Downloading '{result.name}' "
            f"({_fmt_size(result.size)}, {result.chunk_count} chunks) "
            f"from {result.ip}:{result.port}"
        )
        chunks: dict[int, bytes] = {}
        progress = DownloadProgress(result.chunk_count, result.name)
        lock = threading.Lock()

        all_ok = True
        with ThreadPoolExecutor(
            max_workers=DOWNLOAD_WORKERS,
            thread_name_prefix="dl"
        ) as ex:
            futures = {
                ex.submit(
                    self._fetch_with_fallback,
                    i,
                    peer_pool,
                    result,
                    chunks,
                    lock,
                    progress,
                ): i
                for i in range(result.chunk_count)
            }

            for future in as_completed(futures):
                if not future.result():
                    all_ok = False

        if not all_ok:
            missing = result.chunk_count - len(chunks)
            log.error(f"Download incomplete: {missing} chunk(s) missing")
            return None
        # delegate to file_manager: verifies hash, writes file, auto-indexes
        if self.file_mgr is not None:
            return self.file_mgr.save_file(
                result.file_hash, chunks, result.name, result.chunk_count
            )

        # fallback: no file_manager attached
        # unneeded now that file manager isn't broken
        file_data = b"".join(chunks[i] for i in range(result.chunk_count))
        actual_hash = hashlib.sha256(file_data).hexdigest()
        if actual_hash != result.file_hash:
            log.error(f"Integrity check FAILED for '{result.name}'")
            return None
        os.makedirs(dest_dir, exist_ok=True)
        dest_path = _safe_path(os.path.join(dest_dir, result.name))
        with open(dest_path, "wb") as f:
            f.write(file_data)
        log.info(f"Saved '{result.name}' to {dest_path} ({_fmt_size(len(file_data))})")
        return dest_path
    
#smoke test for
if __name__ == "__main__":
    logging.basicConfig(
        format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
        datefmt="%H:%M:%S",
        level=logging.DEBUG,
    )

    # Just test send_message against a running bootstrap
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 6000

    print(f"\nTesting send_message against bootstrap at {host}:{port}\n")

    try:
        resp = send_message(host, port, {"type": "PING"})
        print(f"PING ->{resp}")
        resp = send_message(host, port, {"type": "REGISTER", "port": 5099})
        print(f"REGISTER-> {resp}")
        resp = send_message(host, port, {"type": "GET_PEERS", "port": 5099})
        print(f"GET_PEERS -> {resp}")
    except (ConnectionError, TimeoutError, ValueError) as e:
        print(f"Error: {e}")
        print("bootstrap.py not running (probably).")