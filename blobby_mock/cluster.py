from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Iterable, List

from .chunkserver import ChunkServer
from .client import BlobbyClient
from .metadata import MetadataStore
from .placement import CopysetManager
from .proxy import ProxyServer


@dataclass
class ChunkServerConfig:
    server_id: str
    rack_id: str
    capacity_bytes: int = 1 << 30


class BlobbyCluster:
    """Convenience wrapper that wires together the mock components."""

    def __init__(
        self,
        *,
        servers: Iterable[ChunkServerConfig],
        chunk_size: int = 4 * 1024 * 1024,
        data_chunks: int = 2,
        parity_chunks: int = 1,
    ) -> None:
        self.metadata = MetadataStore()
        self.chunk_servers: Dict[str, ChunkServer] = {}
        self._install_servers(servers)
        copysets = self._build_copysets(data_chunks + parity_chunks)
        self.copysets = CopysetManager(copysets)
        self.proxy = ProxyServer(
            metadata=self.metadata,
            chunk_servers=self.chunk_servers,
            copysets=self.copysets,
            chunk_size=chunk_size,
            data_chunks=data_chunks,
            parity_chunks=parity_chunks,
        )

    def create_client(self) -> BlobbyClient:
        return BlobbyClient(self.proxy)

    # Helpers -------------------------------------------------------------
    def _install_servers(self, servers: Iterable[ChunkServerConfig]) -> None:
        for config in servers:
            self.chunk_servers[config.server_id] = ChunkServer(
                server_id=config.server_id,
                rack_id=config.rack_id,
                capacity_bytes=config.capacity_bytes,
            )

    def _build_copysets(self, group_size: int) -> List[List[str]]:
        server_ids = list(self.chunk_servers.keys())
        if len(server_ids) < group_size:
            raise ValueError("insufficient chunk servers for requested layout")
        server_ids.sort()
        copysets: List[List[str]] = []
        for offset in range(len(server_ids)):
            group = [server_ids[(offset + idx) % len(server_ids)] for idx in range(group_size)]
            copysets.append(group)
        return copysets


__all__ = ["BlobbyCluster", "ChunkServerConfig"]
