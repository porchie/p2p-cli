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
        self._peers: dict[str, dict] = {} 
        self._lock = threading.Lock()
        self._path = Path(persist_path) if persist_path else None
        self._load()


    def add(self, ip, port, verified = False):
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
        new_count = sum(
            1 for p in peers
            if isinstance(p, dict)
            and self.add(p.get("ip", ""), p.get("port", 0))
        )
        return new_count

    def remove(self, ip, port):
        key = _key(ip, port)
        with self._lock:
            if key in self._peers:
                del self._peers[key]
                log.info(f"Removed:      {key}")
        self._save()

    def mark_verified(self, ip, port):
        """Call this after a successful outgoing connection to a peer."""
        key = _key(ip, port)
        with self._lock:
            if key in self._peers:
                self._peers[key]["verified"] = True
                self._peers[key]["last_seen"] = time.time()


    def mark_failed(self, ip, port):
        """
        Call this when a connection attempt fails.
        Marks as unverified; evicts if it has never been verified.
        """
        key = _key(ip, port)
        with self._lock:
            peer = self._peers.get(key)
            if peer:
                if not peer["verified"]:
                    # never verified so drop
                    del self._peers[key]
                    log.info(f"Dropped unverified peer: {key}")
                else:
                    # mark stale, once verified before
                    peer["verified"] = False
                    log.debug(f"Marked unreachable: {key}")
        self._save()


    def get_all(self, verified_only = False):
        """Return a snapshot list of peers."""
        with self._lock:
            peers = list(self._peers.values())
        if verified_only:
            peers = [p for p in peers if p["verified"]]
        #clean dicts 
        return [{"ip": p["ip"], "port": p["port"]} for p in peers]


    def get_verified(self):
        return self.get_all(verified_only=True)


    def contains(self, ip, port):
        with self._lock:
            return _key(ip, port) in self._peers


    def count(self):
        with self._lock:
            return len(self._peers)


    def evict(self):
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
    return f"{ip}:{port}"