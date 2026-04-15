import json
import logging
import threading
import time
from pathlib import Path
from typing import Optional

log = logging.getLogger("peer_registry")


PEER_STALE_AFTER = 300  #5mins


class PeerRegistry:
    """
    Local store of known peers.
    """

    def __init__(self, persist_path = "peers.json"):
        """Initialise an empty registry and load any persisted peers from disk.

        :param persist_path: Path to the JSON file used for persistence, or
            ``None`` to disable persistence.
        :type persist_path: str or None
        """
        self._peers: dict[str, dict] = {} 
        self._lock = threading.Lock()
        self._path = Path(persist_path) if persist_path else None
        self._load()


    def add(self, ip, port, verified = False):
        """Add a new peer or refresh the ``last_seen`` timestamp of an existing one.

        If the peer is new it is persisted to disk immediately.

        :param ip: IP address of the peer.
        :type ip: str
        :param port: Port of the peer.
        :type port: int
        :param verified: Whether the peer has been confirmed reachable.
        :type verified: bool
        :returns: ``True`` if this is a newly added peer, ``False`` if it
            already existed and was only refreshed.
        :rtype: bool
        """
        key = _key(ip, port)
        with self._lock:
            is_new = key not in self._peers
            if is_new:
                self._peers[key] = {
                    "ip":        ip,
                    "port":      port,
                    "last_seen": time.time(),
                    "verified":  verified,
                }
                log.info(f"New peer:     {key}")
            else:
                self._peers[key]["last_seen"] = time.time()
                if verified:
                    self._peers[key]["verified"] = True
                log.debug(f"Refreshed:    {key}")
        if is_new:
            self._save()
        return is_new

    def add_many(self, peers):
        """Add multiple peers from a list of dicts.

        :param peers: Iterable of ``{"ip": str, "port": int}`` dicts.
        :type peers: list[dict]
        :returns: Number of peers that were newly added (not already known).
        :rtype: int
        """
        new_count = sum(
            1 for p in peers
            if isinstance(p, dict)
            and self.add(p.get("ip", ""), p.get("port", 0))
        )
        return new_count

    def remove(self, ip, port):
        """Remove a peer from the registry and persist the change.

        Does nothing if the peer is not currently known.

        :param ip: IP address of the peer to remove.
        :type ip: str
        :param port: Port of the peer to remove.
        :type port: int
        """
        key = _key(ip, port)
        with self._lock:
            if key in self._peers:
                del self._peers[key]
                log.info(f"Removed:      {key}")
        self._save()

    def mark_verified(self, ip, port):
        """Mark a peer as verified, refresh its timestamp, and reset its failure count.

        Does nothing if the peer is not currently known.

        :param ip: IP address of the peer.
        :type ip: str
        :param port: Port of the peer.
        :type port: int
        """
        key = _key(ip, port)
        with self._lock:
            if key in self._peers:
                self._peers[key]["verified"] = True
                self._peers[key]["last_seen"] = time.time()
                self._peers[key]["fail_count"] = 0

    def mark_failed(self, ip, port):
        """Increment a peer's failure counter, dropping it after 3 failures.

        A failed peer has its ``verified`` flag cleared.  Once
        ``fail_count`` reaches 3 the peer is removed from the registry
        entirely and the change is persisted.

        :param ip: IP address of the peer.
        :type ip: str
        :param port: Port of the peer.
        :type port: int
        """
        key = _key(ip, port)
        with self._lock:
            peer = self._peers.get(key)
            if peer:
                peer["verified"] = False
                peer["fail_count"] = peer.get("fail_count", 0) + 1
                if peer["fail_count"] >= 3:
                    del self._peers[key]
                    log.info(f"Dropped peer after 3 failures: {key}")
                else:
                    log.debug(f"Marked unreachable ({peer['fail_count']}/3): {key}")
        self._save()


    def get_all(self, verified_only = False):
        """Return a list of peers.

        :param verified_only: When ``True`` only verified peers are returned.
        :type verified_only: bool
        :returns: List of ``{"ip": str, "port": int}``.
        :rtype: list[dict]
        """
        with self._lock:
            peers = list(self._peers.values())
        if verified_only:
            peers = [p for p in peers if p["verified"]]
        #clean dicts 
        return [{"ip": p["ip"], "port": p["port"]} for p in peers]


    def get_verified(self):
        """Return a snapshot of only verified peers.

        :returns: List of ``{"ip": str, "port": int}``.
        :rtype: list[dict]
        """
        return self.get_all(verified_only=True)


    def contains(self, ip, port):
        """Return whether a peer is currently in the registry.

        :param ip: IP address to check.
        :type ip: str
        :param port: Port to check.
        :type port: int
        :returns: ``True`` if the peer is known, ``False`` otherwise.
        :rtype: bool
        """
        with self._lock:
            return _key(ip, port) in self._peers


    def count(self):
        """Return the number of peers currently in the registry.

        :returns: Peer count.
        :rtype: int
        """
        with self._lock:
            return len(self._peers)


    def evict(self):
        """Remove unverified peers that have not been seen within :data:`PEER_STALE_AFTER` seconds.

        :returns: Number of peers evicted.
        :rtype: int
        """
        cutoff = time.time() - PEER_STALE_AFTER
        evicted = []
        with self._lock:
            for key, peer in list(self._peers.items()):
                if not peer["verified"] and peer["last_seen"] < cutoff:
                    evicted.append(key)
                    del self._peers[key]
        if evicted:
            log.info(f"Evicted {len(evicted)} stale unverified peer(s)")
            self._save()
        return len(evicted)


    def _save(self):
        """Serialise the current peer list to the JSON persistence file.
        """
        if not self._path:
            return
        try:
            with self._lock:
                data = list(self._peers.values())
            self._path.write_text(json.dumps(data, indent=2))
            log.debug(f"Saved {len(data)} peer(s) to {self._path}")
        except OSError as e:
            log.warning(f"Could not save peer list: {e}")

    def _load(self):
        """Load peers from the JSON persistence file, if it exists.
        """
        if not self._path or not self._path.exists():
            return
        try:
            raw = self._path.read_text()
            data = json.loads(raw)
            with self._lock:
                for entry in data:
                    key = _key(entry["ip"], entry["port"])
                    entry["last_seen"] = time.time()
                    entry["verified"] = False  
                    self._peers[key] = entry
            log.info(f"Loaded {len(self._peers)} peer(s) from {self._path}")
        except (OSError, json.JSONDecodeError, KeyError) as e:
            log.warning(f"Could not load peer list from disk: {e}")


def _key(ip, port):
    """Return the registry key for an ``ip``/``port`` pair.

    :param ip: Peer IP address.
    :type ip: str
    :param port: Peer port.
    :type port: int
    :returns: String of the form ``"ip:port"``.
    :rtype: str
    """
    return f"{ip}:{port}"