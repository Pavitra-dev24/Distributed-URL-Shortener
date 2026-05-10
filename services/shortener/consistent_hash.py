import hashlib
import threading
from bisect import bisect_left, insort
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class Node:
    node_id: str
    host: str
    port: int
    healthy: bool = True
    vnodes: list = field(default_factory=list)

    @property
    def url(self):
        return f"http://{self.host}:{self.port}"


class ConsistentHashRing:
    def __init__(self, vnodes_per_node: int = 100):
        self._vnodes_per_node = vnodes_per_node
        self._ring: list[int] = []
        self._ring_map: dict[int, str] = {}
        self._nodes: dict[str, Node] = {}
        self._lock = threading.RLock()

    def _hash(self, key: str) -> int:
        return int(hashlib.md5(key.encode()).hexdigest(), 16) % (2 ** 32)

    def add_node(self, node: Node):
        with self._lock:
            if node.node_id in self._nodes:
                return
            for i in range(self._vnodes_per_node):
                pos = self._hash(f"{node.node_id}#{i}")
                if pos not in self._ring_map:
                    insort(self._ring, pos)
                    self._ring_map[pos] = node.node_id
                    node.vnodes.append(pos)
            self._nodes[node.node_id] = node

    def remove_node(self, node_id: str):
        with self._lock:
            if node_id not in self._nodes:
                return
            node = self._nodes.pop(node_id)
            for pos in node.vnodes:
                if pos in self._ring_map:
                    idx = bisect_left(self._ring, pos)
                    if idx < len(self._ring) and self._ring[idx] == pos:
                        self._ring.pop(idx)
                    del self._ring_map[pos]

    def get_nodes(self, key: str, replicas: int = 2) -> tuple[Optional[Node], Optional[Node]]:
        with self._lock:
            if not self._ring:
                return None, None
            pos = self._hash(key)
            idx = bisect_left(self._ring, pos) % len(self._ring)
            seen = set()
            result = []
            for i in range(len(self._ring)):
                vpos = self._ring[(idx + i) % len(self._ring)]
                nid = self._ring_map[vpos]
                if nid not in seen:
                    seen.add(nid)
                    result.append(self._nodes[nid])
                if len(result) >= replicas:
                    break
            primary = result[0] if result else None
            secondary = result[1] if len(result) > 1 else None
            return primary, secondary

    def mark_unhealthy(self, node_id: str):
        with self._lock:
            if node_id in self._nodes:
                self._nodes[node_id].healthy = False

    def list_nodes(self) -> list[Node]:
        with self._lock:
            return list(self._nodes.values())

    def stats(self) -> dict:
        with self._lock:
            total = sum(len(n.vnodes) for n in self._nodes.values())
            return {
                "nodes": len(self._nodes),
                "distribution": {
                    nid: round(len(n.vnodes) / total * 100, 1) if total else 0
                    for nid, n in self._nodes.items()
                }
            }
