from __future__ import annotations

import uuid
from dataclasses import replace
from typing import Dict, List

from .chunkserver import ChunkServer
from .coding import generate_parity
from .metadata import BlockMetadata, ChunkMetadata, FileMetadata, MetadataStore
from .placement import CopysetManager


class ProxyServer:
    """Handles metadata operations and write steering for clients."""

    def __init__(
        self,
        metadata: MetadataStore,
        chunk_servers: Dict[str, ChunkServer],
        copysets: CopysetManager,
        *,
        chunk_size: int = 1 << 20,
        data_chunks: int = 2,
        parity_chunks: int = 1,
    ) -> None:
        self.metadata = metadata
        self.chunk_servers = chunk_servers
        self.copysets = copysets
        self.chunk_size = chunk_size
        self.data_chunks = data_chunks
        self.parity_chunks = parity_chunks
        self.total_chunks = data_chunks + parity_chunks
        self._validate_copysets()

    # Metadata operations -------------------------------------------------
    def list(self, path: str) -> List[str]:
        return self.metadata.list(path)

    def mkdir(self, path: str) -> None:
        self.metadata.mkdir(path)

    def rmdir(self, path: str) -> None:
        self.metadata.rmdir(path)

    def create_file(self, path: str) -> None:
        self.metadata.create_file(path)

    def delete_file(self, path: str) -> None:
        self.metadata.delete_file(path)

    def describe_file(self, path: str) -> FileMetadata:
        file_meta = self.metadata.get_file(path)
        return replace(file_meta, blocks=list(file_meta.blocks))

    def file_size(self, path: str) -> int:
        return self.metadata.get_file(path).size

    def get_chunk_metadata(self, chunk_id: str) -> ChunkMetadata:
        chunk_meta = self.metadata.get_chunk(chunk_id)
        return replace(chunk_meta, servers=list(chunk_meta.servers))

    # Write path ----------------------------------------------------------
    def store_block(self, path: str, block_index: int, payload: bytes) -> None:
        copyset = self.copysets.choose(f"{path}:{block_index}")
        if len(copyset) < self.total_chunks:
            raise RuntimeError("copyset too small for configured layout")
        block_id = str(uuid.uuid4())
        block = BlockMetadata(block_id=block_id, index=block_index)
        chunk_records: List[ChunkMetadata] = []
        padded_data_chunks: List[bytes] = []

        for order in range(self.data_chunks):
            start = order * self.chunk_size
            end = start + self.chunk_size
            piece = payload[start:end]
            padded = piece.ljust(self.chunk_size, b"\x00")
            padded_data_chunks.append(padded)
            chunk_id = f"{block_id}:d{order}"
            server_id = copyset[order]
            server = self.chunk_servers[server_id]
            server.store_chunk(chunk_id, padded)
            chunk_records.append(
                ChunkMetadata(
                    chunk_id=chunk_id,
                    size=len(piece),
                    servers=[server_id],
                    block_index=block_index,
                    order=order,
                    is_parity=False,
                )
            )
            block.chunk_ids.append(chunk_id)

        parity_payloads = generate_parity(padded_data_chunks, self.parity_chunks)
        for idx, parity in enumerate(parity_payloads):
            order = self.data_chunks + idx
            chunk_id = f"{block_id}:p{idx}"
            server_id = copyset[order]
            server = self.chunk_servers[server_id]
            server.store_chunk(chunk_id, parity)
            chunk_records.append(
                ChunkMetadata(
                    chunk_id=chunk_id,
                    size=len(parity),
                    servers=[server_id],
                    block_index=block_index,
                    order=order,
                    is_parity=True,
                )
            )
            block.chunk_ids.append(chunk_id)

        self.metadata.record_chunks(path, block, chunk_records, bytes_appended=len(payload))

    def _validate_copysets(self) -> None:
        expected = self.total_chunks
        for group in self.copysets.copysets:
            if len(group) < expected:
                raise ValueError("copyset smaller than chunk requirement")
            racks = {self.chunk_servers[server_id].rack_id for server_id in group}
            if len(racks) < min(len(group), 2):
                continue

