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
DOWNLOAD_WORKERS = 4    # parallel chunk-fetch threads
MAX_CHUNK_RETRIES = 3   # how many peers to try before giving up on a chunk

class ChunkError(Exception):
    """Chunk failed integrity checks"""


def _fmt_size(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def _safe_path(path):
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

class SearchResult:
    

    def __init__(self, ip, port, metadata):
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
    """purely for cli clarity"""

    def __init__(self, total_chunks, file_name):
        self.total_chunks = total_chunks
        self.file_name = file_name
        self.done_chunks = 0
        self.failed_chunks = 0
        self._lock = threading.Lock()


    def record_success(self):
        with self._lock:
            self.done_chunks += 1
    

    def record_failure(self):
        with self._lock:
            self.failed_chunks += 1

    
    @property
    def percent(self):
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


    def __init__(
        self,
        bootstrap_host, bootstrap_port, my_port, registry,
        file_manager= None,
        my_ip = None,
        progress_callback = None,
    ):
        self.registry  = registry
        self.file_mgr  = file_manager
        self.my_port   = my_port
        self.progress_callback = progress_callback

        self._bootstrap = BootClient(
            host=bootstrap_host,
            port=bootstrap_port,
            my_port=my_port,
            my_ip=my_ip,
        )
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._heartbeat_stop   = threading.Event()
    
    def register_with_bootstrap(self):
        ok = self._bootstrap.register()
        peers = self._bootstrap.get_peers()
        if peers:
            new = self.registry.add_many(peers)
            log.info(f"Seeded registry with {len(peers)} peer(s) ({new} new)")
        return ok
    

    def start_heartbeat(self, interval=30):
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
        self._heartbeat_stop.set()


    def _heartbeat_loop(self, interval):
        while not self._heartbeat_stop.wait(interval):
            self._bootstrap.register()
            peers = self._bootstrap.get_peers()
            if peers:
                self.registry.add_many(peers)

    def _announce_one(self, peer, msg):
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

    def _fetch_with_fallback(self, idx,peer_pool,
    result, chunks, lock, progress):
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
        if result.chunk_count == 0:
            log.error("Download: chunk_count is 0 - metadata is probs wrong")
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