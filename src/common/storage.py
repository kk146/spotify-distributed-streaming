"""Distributed Sharded & Replicated Object Storage."""

from __future__ import annotations

import bisect
import hashlib
import threading
from dataclasses import dataclass, field
from typing import Dict, List, Tuple


@dataclass
class StorageNode:
    node_id: str
    healthy: bool = True
    objects: Dict[str, bytes] = field(default_factory=dict)
    read_count: int = 0
    write_count: int = 0


class ConsistentHashRing:
    """Consistent hash ring with virtual nodes for even shard placement."""

    def __init__(self, nodes: List[str], virtual_nodes: int = 32):
        self._virtual_nodes = virtual_nodes
        self._ring: List[Tuple[int, str]] = []
        self._keys: List[int] = []
        for node in nodes:
            self.add_node(node)

    @staticmethod
    def _hash(key: str) -> int:
        return int(hashlib.md5(key.encode("utf-8")).hexdigest(), 16)

    def add_node(self, node_id: str) -> None:
        for i in range(self._virtual_nodes):
            h = self._hash(f"{node_id}#vn{i}")
            idx = bisect.bisect_left(self._keys, h)
            self._keys.insert(idx, h)
            self._ring.insert(idx, (h, node_id))

    def get_preference_list(self, object_key: str, count: int) -> List[str]:
        if not self._ring:
            return []
        h = self._hash(object_key)
        idx = bisect.bisect_left(self._keys, h)
        result: List[str] = []
        seen = set()
        n = len(self._ring)
        for offset in range(n):
            _, node_id = self._ring[(idx + offset) % n]
            if node_id not in seen:
                seen.add(node_id)
                result.append(node_id)
                if len(result) >= count:
                    break
        return result


class DistributedObjectStore:
    """Fault-tolerant distributed object store for audio chunks and analytics files."""

    def __init__(self, node_ids: List[str], replication_factor: int = 2):
        if not node_ids:
            raise ValueError("At least one storage node is required.")
        self._lock = threading.RLock()
        self.replication_factor = min(replication_factor, len(node_ids))
        self.nodes: Dict[str, StorageNode] = {nid: StorageNode(node_id=nid) for nid in node_ids}
        self._ring = ConsistentHashRing(node_ids)
        self.failover_reads = 0

    def put(self, key: str, data: bytes) -> List[str]:
        with self._lock:
            candidates = self._ring.get_preference_list(key, len(self.nodes))
            written_nodes: List[str] = []
            for nid in candidates:
                node = self.nodes[nid]
                if node.healthy:
                    node.objects[key] = data
                    node.write_count += 1
                    written_nodes.append(nid)
                    if len(written_nodes) >= self.replication_factor:
                        break
            if not written_nodes:
                raise RuntimeError("No healthy storage nodes available for write.")
            return written_nodes

    def get(self, key: str) -> Tuple[bytes, str]:
        with self._lock:
            candidates = self._ring.get_preference_list(key, len(self.nodes))
            for idx, nid in enumerate(candidates):
                node = self.nodes[nid]
                if node.healthy and key in node.objects:
                    if idx > 0:
                        self.failover_reads += 1
                    node.read_count += 1
                    return node.objects[key], nid
            raise KeyError(f"Object '{key}' not found on any healthy replica.")

    def delete(self, key: str) -> int:
        with self._lock:
            deleted = 0
            for node in self.nodes.values():
                if key in node.objects:
                    del node.objects[key]
                    deleted += 1
            return deleted

    def set_node_health(self, node_id: str, healthy: bool) -> None:
        with self._lock:
            if node_id not in self.nodes:
                raise KeyError(f"Unknown storage node: {node_id}")
            self.nodes[node_id].healthy = healthy

    def stats(self) -> Dict[str, object]:
        with self._lock:
            return {
                "replication_factor": self.replication_factor,
                "failover_reads": self.failover_reads,
                "nodes": {
                    nid: {
                        "healthy": n.healthy,
                        "object_count": len(n.objects),
                        "reads": n.read_count,
                        "writes": n.write_count,
                    }
                    for nid, n in self.nodes.items()
                },
            }


class AzureBlobStorageAdapter:
    """Production adapter backed by Azure Blob Storage / ADLS Gen2."""

    def __init__(self, connection_string: str, container_name: str):
        from azure.storage.blob import BlobServiceClient  # type: ignore

        self._client = BlobServiceClient.from_connection_string(connection_string)
        self._container = self._client.get_container_client(container_name)
        try:
            self._container.create_container()
        except Exception:
            pass

    def put(self, key: str, data: bytes) -> List[str]:
        self._container.upload_blob(name=key, data=data, overwrite=True)
        return ["azure-blob-primary"]

    def get(self, key: str) -> Tuple[bytes, str]:
        blob = self._container.download_blob(key)
        return blob.readall(), "azure-blob-primary"

    def delete(self, key: str) -> int:
        self._container.delete_blob(key)
        return 1
