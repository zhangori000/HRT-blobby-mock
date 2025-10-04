from __future__ import annotations

from typing import Dict, List, Optional

from .chunkserver import ChunkServer
from .coding import generate_parity, reconstruct_missing
from .metadata import MetadataStore
from .placement import CopysetManager
from .proxy import ProxyServer


class RepairService:
    """Simple repair worker that rehydrates missing chunks."""

    def __init__(
        self,
        *,
        metadata: MetadataStore,
        chunk_servers: Dict[str, ChunkServer],
        proxy: ProxyServer,
        copysets: CopysetManager,
    ) -> None:
        self.metadata = metadata
        self.chunk_servers = chunk_servers
        self.proxy = proxy
        self.copysets = copysets

    def scan_once(self) -> List[str]:
        repaired: List[str] = []
        for chunk_id in self.metadata.iter_chunk_ids():
            chunk_meta = self.metadata.get_chunk(chunk_id)
            if self._chunk_healthy(chunk_meta):
                continue
            payload = self._rebuild_chunk(chunk_meta)
            target = self._select_target(chunk_meta)
            target.store_chunk(chunk_id, payload)
            self.metadata.update_chunk_servers(chunk_id, [target.server_id])
            repaired.append(chunk_id)
        return repaired

    def run_until_stable(self, max_iterations: int = 5) -> List[str]:
        """Run scan passes until no repairs are needed or limit reached."""
        all_repairs: List[str] = []
        for _ in range(max_iterations):
            repaired = self.scan_once()
            all_repairs.extend(repaired)
            if not repaired:
                break
        return all_repairs

    # Internal helpers ---------------------------------------------------
    def _chunk_healthy(self, chunk_meta) -> bool:
        server_id = chunk_meta.servers[0]
        server = self.chunk_servers[server_id]
        return server.healthy and server.has_chunk(chunk_meta.chunk_id)

    def _select_target(self, chunk_meta) -> ChunkServer:
        owner_path = self.metadata.get_chunk_owner(chunk_meta.chunk_id)
        copyset = self.copysets.choose(f"{owner_path}:{chunk_meta.block_index}")
        preferred_id = copyset[chunk_meta.order % len(copyset)]
        preferred = self.chunk_servers.get(preferred_id)
        if preferred and preferred.healthy:
            return preferred
        for server_id in copyset:
            server = self.chunk_servers[server_id]
            if server.healthy:
                return server
        for server in self.chunk_servers.values():
            if server.healthy:
                return server
        raise RuntimeError("no healthy chunk servers available for repair")

    def _rebuild_chunk(self, chunk_meta) -> bytes:
        owner_path = self.metadata.get_chunk_owner(chunk_meta.chunk_id)
        file_meta = self.metadata.get_file(owner_path)
        block = next(b for b in file_meta.blocks if chunk_meta.chunk_id in b.chunk_ids)
        if chunk_meta.is_parity:
            data_payloads = []
            for order in range(self.proxy.data_chunks):
                chunk_id = block.chunk_ids[order]
                meta = self.proxy.get_chunk_metadata(chunk_id)
                server = self.chunk_servers[meta.servers[0]]
                if not server.has_chunk(chunk_id):
                    raise IOError("cannot rebuild parity with missing data chunk")
                data_payloads.append(server.read_chunk_range(chunk_id, 0, self.proxy.chunk_size))
            parity_chunks = generate_parity(data_payloads, 1)
            return parity_chunks[0]
        # data chunk recovery
        present: Dict[int, bytes] = {}
        missing_index = chunk_meta.order
        parity_payload: Optional[bytes] = None
        for order in range(self.proxy.data_chunks):
            chunk_id = block.chunk_ids[order]
            meta = self.proxy.get_chunk_metadata(chunk_id)
            server = self.chunk_servers[meta.servers[0]]
            if not server.has_chunk(chunk_id) or not server.healthy:
                continue
            payload = server.read_chunk_range(chunk_id, 0, self.proxy.chunk_size)
            present[order] = payload
        for order in range(self.proxy.data_chunks, self.proxy.data_chunks + self.proxy.parity_chunks):
            if order >= len(block.chunk_ids):
                continue
            parity_meta = self.proxy.get_chunk_metadata(block.chunk_ids[order])
            server = self.chunk_servers[parity_meta.servers[0]]
            if not server.has_chunk(parity_meta.chunk_id) or not server.healthy:
                continue
            parity_payload = server.read_chunk_range(parity_meta.chunk_id, 0, self.proxy.chunk_size)
            break
        if parity_payload is None:
            raise IOError("parity unavailable; cannot rebuild chunk")
        recovered = reconstruct_missing(present, parity_payload, self.proxy.data_chunks, missing_index)
        return recovered

__all__ = ["RepairService"]
