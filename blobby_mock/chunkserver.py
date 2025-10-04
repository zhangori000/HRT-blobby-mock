from __future__ import annotations

from dataclasses import dataclass, field
from threading import RLock
from typing import Dict


@dataclass
class ChunkServer:
    server_id: str
    rack_id: str
    capacity_bytes: int
    healthy: bool = True
    _chunks: Dict[str, bytes] = field(default_factory=dict)
    _lock: RLock = field(default_factory=RLock, init=False)

    def store_chunk(self, chunk_id: str, data: bytes) -> None:
        if not self.healthy:
            raise IOError(f"server {self.server_id} unavailable")
        if len(data) > self.capacity_bytes:
            raise IOError("chunk exceeds capacity")
        with self._lock:
            self._chunks[chunk_id] = data

    def read_chunk_range(self, chunk_id: str, offset: int, length: int) -> bytes:
        if not self.healthy:
            raise IOError(f"server {self.server_id} unavailable")
        with self._lock:
            payload = self._chunks[chunk_id]
        end = offset + length
        return payload[offset:end]

    def has_chunk(self, chunk_id: str) -> bool:
        with self._lock:
            return chunk_id in self._chunks

    def remove_chunk(self, chunk_id: str) -> None:
        with self._lock:
            self._chunks.pop(chunk_id, None)
