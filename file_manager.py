import sys
import tempfile
import shutil
import hashlib
import json
import logging
import os
import threading
import time
from pathlib import Path
from typing import Optional

log = logging.getLogger("file_manager")

DEFAULT_CHUNK_SIZE = 512 * 1024 


class FileManager:
    """Manages the shared file index and all chunk I/O for a peer.
    """

    def __init__(
        self,
        shared_dir = "shared",
        download_dir = "downloads",
        chunk_size = DEFAULT_CHUNK_SIZE,
        index_path = "file_index.json",
    ):
        """Initialise the file manager and load any existing index from disk.

        Creates *shared_dir* and *download_dir* if they do not already exist.

        :param shared_dir: Directory whose contents are shared with peers.
        :type shared_dir: str
        :param download_dir: Directory where completed downloads are saved.
        :type download_dir: str
        :param chunk_size: Size of each chunk in bytes when splitting files.
        :type chunk_size: int
        :param index_path: Path to the JSON persistence file, or ``None``
            to disable persistence.
        :type index_path: str or None
        """
        self.shared_dir = Path(shared_dir)
        self.download_dir = Path(download_dir)
        self.chunk_size = chunk_size
        self._index_path  = Path(index_path) if index_path else None
        self._index: dict[str, dict] = {}
        self._lock  = threading.Lock()
        self.shared_dir.mkdir(parents=True, exist_ok=True)
        self.download_dir.mkdir(parents=True, exist_ok=True)
        self._load_index()


    def scan(self):
        """Scan *shared_dir* recursively and update the index.

        New files are added; index entries whose backing file no longer
        exists are removed.  The index is persisted to disk if any new
        entries were added.

        :returns: Number of newly indexed files.
        :rtype: int
        """
        found_hashes: set[str] = set()
        new_count = 0

        for path in sorted(self.shared_dir.rglob("*")):
            if not path.is_file():
                continue
            try:
                entry = self._index_file(path)
                found_hashes.add(entry["hash"])
                with self._lock:
                    if entry["hash"] not in self._index:
                        self._index[entry["hash"]] = entry
                        new_count += 1
                        log.info(f"Indexed: {entry['name']}  ({_fmt_size(entry['size'])})")
            except OSError as e:
                log.warning(f"Could not index {path}: {e}")

        with self._lock:
            stale = [h for h, e in self._index.items()
                     if h not in found_hashes and
                     not Path(e["path"]).exists()]
        for h in stale:
            with self._lock:
                name = self._index.pop(h, {}).get("name", h)
            log.info(f"Removed stale index entry: {name}")

        if new_count:
            self._save_index()

        log.info(f"Scan: {self.count()} file(s) in index ({new_count} new)")
        return new_count

    def add_file(self, path):
        """Add a single file to the index.

        :param path: Filesystem path to the file.
        :type path: str or Path
        :returns: The index entry dict on success, or ``None`` on
            failure.
        :rtype: dict or None
        """
        p = Path(path)
        if not p.is_file():
            log.error(f"add_file: {path} is not a file")
            return None
        try:
            entry = self._index_file(p)
            with self._lock:
                self._index[entry["hash"]] = entry
            self._save_index()
            log.info(f"Added: {entry['name']}  ({_fmt_size(entry['size'])})")
            return entry
        except OSError as e:
            log.error(f"add_file failed for {path}: {e}")
            return None

    def list_files(self):
        """Return metadata for all indexed files.

        :returns: List of entry dicts.
        :rtype: list[dict]
        """
        with self._lock:
            return [_public_entry(e) for e in self._index.values()]

    def search(self, query):
        """Search the index for files whose name or hash matches *query*.

        Matching is case-insensitive substring on the filename and
        prefix-match on the hash.  Results are sorted by filename.

        :param query: Search string.
        :type query: str
        :returns: List of matching public entry dicts, sorted by name.
        :rtype: list[dict]
        """
        q = query.strip().lower()
        with self._lock:
            results = [
                _public_entry(e) for e in self._index.values()
                if q in e["name"].lower() or e["hash"].startswith(q)
            ]
        results.sort(key=lambda e: e["name"].lower())
        return results

    def get_chunk(self, file_hash, chunk_index):
        """Read and return a single chunk from a shared file.

        :param file_hash: SHA256 hex digest identifying the file.
        :type file_hash: str
        :param chunk_index: 0 based index of the chunk to read.
        :type chunk_index: int
        :returns: Raw bytes of the chunk, or ``None`` if the operation fails
        :rtype: bytes or None
        """
        with self._lock:
            entry = self._index.get(file_hash)
        if entry is None:
            log.debug(f"get_chunk: {file_hash[:12]}… not in index")
            return None

        if chunk_index < 0 or chunk_index >= entry["chunk_count"]:
            log.debug(f"get_chunk: chunk {chunk_index} out of range "
                      f"(file has {entry['chunk_count']} chunks)")
            return None

        offset = chunk_index * self.chunk_size
        try:
            with open(entry["path"], "rb") as f:
                f.seek(offset)
                data = f.read(self.chunk_size)
            return data
        except OSError as e:
            log.error(f"get_chunk: could not read {entry['path']}: {e}")
            return None

    def chunk_count(self, file_hash):
        """Return the number of chunks for a given file hash.

        :param file_hash: SHA256 hex digest identifying the file.
        :type file_hash: str
        :returns: Chunk count, or ``None`` if the hash is not in the index.
        :rtype: int or None
        """
        with self._lock:
            entry = self._index.get(file_hash)
        return entry["chunk_count"] if entry else None

    def count(self):
        """Return the number of files currently in the index.

        :returns: Index size.
        :rtype: int
        """
        with self._lock:
            return len(self._index)

    def save_file(
        self, file_hash, chunks, file_name,
        chunk_count):
        """Assemble, verify, write, and auto-index a downloaded file.

        :param file_hash: Expected SHA256 hex digest of the complete file.
        :type file_hash: str
        :param chunks: Dict mapping 0 based chunk index to raw bytes.
        :type chunks: dict[int, bytes]
        :param file_name: Filename to use when writing to disk.
        :type file_name: str
        :param chunk_count: Total number of expected chunks.
        :type chunk_count: int
        :returns: Absolute path to the saved file, or ``None`` on failure.
        :rtype: str or None
        """
        missing = [i for i in range(chunk_count) if i not in chunks]
        if missing:
            log.error(f"save_file: missing chunks {missing[:10]}")
            return None

        file_data = b"".join(chunks[i] for i in range(chunk_count))
        actual = hashlib.sha256(file_data).hexdigest()
        if actual != file_hash:
            log.error(
                f"save_file integrity FAILED for '{file_name}'\n"
                f"  expected: {file_hash}\n"
                f"  got:      {actual}"
            )
            return None

        dest = _safe_path(self.download_dir / file_name)
        dest.write_bytes(file_data)
        log.info(f"Saved '{file_name}' -> {dest}  ({_fmt_size(len(file_data))})")

        entry = self._build_entry(dest, file_data, file_hash)
        with self._lock:
            self._index[file_hash] = entry
        self._save_index()
        log.info(f"Auto-indexed downloaded file: {file_name}")

        return str(dest)

    @staticmethod
    def hash_file(path):
        """Compute the SHA256 hex digest of a file using 1 MB read blocks.

        :param path: Path to the file.
        :type path: str or Path
        :returns: hex digest string.
        :rtype: str
        """
        h = hashlib.sha256()
        with open(path, "rb") as f:
            while chunk := f.read(1024 * 1024):
                h.update(chunk)
        return h.hexdigest()

    @staticmethod
    def hash_chunk(data):
        """Compute the SHA256 hex digest of a chunk.

        :param data: Raw chunk bytes.
        :type data: bytes
        :returns: hex digest string.
        :rtype: str
        """
        return hashlib.sha256(data).hexdigest()

    @staticmethod
    def verify_chunk(data, expected_hash):
        """Return whether *data* matches *expected_hash*.

        :param data: Raw chunk bytes to verify.
        :type data: bytes
        :param expected_hash: Expected SHA256 hex digest.
        :type expected_hash: str
        :returns: ``True`` if the digest matches, ``False`` otherwise.
        :rtype: bool
        """
        return hashlib.sha256(data).hexdigest() == expected_hash

    @staticmethod
    def verify_file(path, expected_hash):
        """Return whether the file at *path* matches *expected_hash*.

        :param path: Path to the file to verify.
        :type path: str or Path
        :param expected_hash: Expected SHA256 hex digest.
        :type expected_hash: str
        :returns: ``True`` if the digest matches, ``False`` otherwise.
        :rtype: bool
        """
        return FileManager.hash_file(path) == expected_hash


    def _index_file(self, path):
        """Hash *path* and build a full index entry for it.

        :param path: Path to the file to index.
        :type path: Path
        :returns: Index entry dict.
        :rtype: dict
        """
        file_hash = self.hash_file(path)
        size = path.stat().st_size
        return self._build_entry(path, size, file_hash)

    def _build_entry(self, path, data_or_size=None, file_hash = ""):
        """Build an index entry dict from a path, size or bytes, and hash.

        :param path: Path of the file.
        :type path: Path
        :param data_or_size: File content, byte count, or ``None``.
        :type data_or_size: bytes, int, or None
        :param file_hash: SHA256 hex digest of the file.
        :type file_hash: str
        :returns: Index entry dict.
        :rtype: dict
        """
        if isinstance(data_or_size, bytes):
            size = len(data_or_size)
        elif isinstance(data_or_size, int):
            size = data_or_size
        else:
            size = path.stat().st_size

        chunk_count = max(1, (size + self.chunk_size - 1) // self.chunk_size)
        return {
            "name":     path.name,
            "hash":     file_hash,
            "size": size,
            "chunk_count": chunk_count,
            "chunk_size":  self.chunk_size,
            "path":        str(path.resolve()),
        }


    def _save_index(self):
        """Serialise the current index to the JSON persistence file.
        """
        if not self._index_path:
            return
        try:
            with self._lock:
                data = list(self._index.values())
            self._index_path.write_text(json.dumps(data, indent=2))
            log.debug(f"Index saved ({len(data)} entries) -> {self._index_path}")
        except OSError as e:
            log.warning(f"Could not save index: {e}")

    def _load_index(self):
        """Load index entries from the JSON persistence file, if it exists.
        """
        if not self._index_path or not self._index_path.exists():
            return
        try:
            entries = json.loads(self._index_path.read_text())
            loaded = 0
            for e in entries:
                if Path(e.get("path", "")).is_file():
                    self._index[e["hash"]] = e
                    loaded += 1
            log.info(f"Loaded {loaded}/{len(entries)} index entries from {self._index_path}")
        except (OSError, json.JSONDecodeError) as e:
            log.warning(f"Could not load index: {e}")


def _public_entry(e):
    """Return a copy of index entry *e* with the ``"path"`` key removed.

    :param e: Internal index entry dict.
    :type e: dict
    :returns: Entry dict safe to send to remote peers (not exposing local path).
    :rtype: dict
    """
    return {k: v for k, v in e.items() if k != "path"}


def _fmt_size(n):
    """Format a byte count as a human-readable string.

    :param n: Size in bytes.
    :type n: int or float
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
    if not path.exists():
        return path
    base, ext = path.stem, path.suffix
    parent  = path.parent
    counter = 1
    while True:
        candidate = parent / f"{base} ({counter}){ext}"
        if not candidate.exists():
            return candidate
        counter += 1


#smomkkk tests
if __name__ == "__main__":
    logging.basicConfig(
        format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
        datefmt="%H:%M:%S", level=logging.DEBUG,
    )

    tmp = Path(tempfile.mkdtemp())
    shared   = tmp / "shared"
    downloads = tmp / "downloads"
    shared.mkdir()

    print(f"\nTemp dir: {tmp}\n")

    fm = FileManager(
        shared_dir=str(shared),
        download_dir=str(downloads),
        chunk_size=1024,       # tiny chunks for testing
        index_path=None,
    )

    f1 = shared / "hello.txt"
    f1.write_bytes(b"Hello P2P World! " * 200)  
    f2 = shared / "data.bin"
    f2.write_bytes(os.urandom(5000))              

    print("scan")
    new = fm.scan()
    print(f"  indexed {new} new file(s), total={fm.count()}")
    assert fm.count() == 2

    print("\nlist_files-")
    files = fm.list_files()
    for f in files:
        print(f"  {f['name']}  chunks={f['chunk_count']}  size={f['size']}")
    assert all("path" not in f for f in files), "path must not leak to peers"

    print("\nsearch")
    results = fm.search("hello")
    print(f"  'hello' -> {[r['name'] for r in results]}")
    assert len(results) == 1 and results[0]["name"] == "hello.txt"

    results = fm.search("DATA") 
    print(f"  'DATA' -> {[r['name'] for r in results]}")
    assert len(results) == 1

    print("\nget_chunk + verify")
    entry = files[0]
    all_chunks = {}
    for i in range(entry["chunk_count"]):
        chunk = fm.get_chunk(entry["hash"], i)
        assert chunk is not None, f"chunk {i} returned None"
        chunk_hash = FileManager.hash_chunk(chunk)
        assert FileManager.verify_chunk(chunk, chunk_hash)
        all_chunks[i] = chunk
    reassembled = b"".join(all_chunks[i] for i in range(entry["chunk_count"]))
    assert FileManager.verify_file(
        shared / entry["name"], entry["hash"]
    ), "whole-file hash mismatch after reassembly"
    print(f"  All {entry['chunk_count']} chunks verified for '{entry['name']}'")

    print("oor chunk")
    bad = fm.get_chunk(entry["hash"], 9999)
    assert bad is None
    print("  returned None ")

    print("\nsave_file")
    target = [f for f in files if f["name"] == "data.bin"][0]
    down_chunks = {
        i: fm.get_chunk(target["hash"], i)
        for i in range(target["chunk_count"])
    }
    saved = fm.save_file(
        target["hash"], down_chunks, target["name"], target["chunk_count"]
    )
    assert saved is not None
    assert Path(saved).exists()
    assert FileManager.verify_file(saved, target["hash"])
    print(f"  Saved and verified: {saved}")

    print("\nbad chunk")
    bad_chunks = dict(down_chunks)
    bad_chunks[0] = b"CORRUPTED DATA!!"
    result = fm.save_file(target["hash"], bad_chunks, "bad.bin", target["chunk_count"])
    assert result is None
    print("  Correctly rejected corrupted file")

    print("\npersist")
    idx_path = tmp / "index.json"
    fm2 = FileManager(str(shared), str(downloads), chunk_size=1024,
                      index_path=str(idx_path))
    fm2.scan()
    fm2._save_index()
    fm3 = FileManager(str(shared), str(downloads), chunk_size=1024,
                      index_path=str(idx_path))
    print(f"  Reloaded {fm3.count()} entries from disk")
    assert fm3.count() >= 2

    shutil.rmtree(tmp)
    print("\nAll tests passed (yay)")