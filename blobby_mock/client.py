from __future__ import annotations

from typing import Dict, Optional

from .chunkserver import ChunkServer
from .coding import reconstruct_missing
from .proxy import ProxyServer


class BlobbyClient:
    """Client API mirroring the blog specification."""

    def __init__(self, proxy: ProxyServer) -> None:
        self._proxy = proxy
        self._chunk_servers: Dict[str, ChunkServer] = proxy.chunk_servers
        self._chunk_size = proxy.chunk_size
        self._data_chunks = proxy.data_chunks
        self._parity_chunks = proxy.parity_chunks
        self._block_bytes = self._chunk_size * self._data_chunks

    # Metadata ------------------------------------------------------------
    def list(self, path: str):
        return self._proxy.list(path)

    def rm(self, path: str) -> None:
        self._proxy.delete_file(path)

    def rmdir(self, path: str) -> None:
        self._proxy.rmdir(path)

    def mkdir(self, path: str) -> None:
        self._proxy.mkdir(path)

    # Writing -------------------------------------------------------------
    def create(self, path: str):
        self._proxy.create_file(path)
        file_meta = self._proxy.describe_file(path)
        return _Writer(
            proxy=self._proxy,
            chunk_servers=self._chunk_servers,
            path=path,
            start_block=len(file_meta.blocks),
            block_bytes=self._block_bytes,
        )

    # Reading -------------------------------------------------------------
    def open(self, path: str):
        file_meta = self._proxy.describe_file(path)
        file_size = self._proxy.file_size(path)
        return _Reader(
            proxy=self._proxy,
            chunk_servers=self._chunk_servers,
            chunk_size=self._chunk_size,
            data_chunks=self._data_chunks,
            parity_chunks=self._parity_chunks,
            block_bytes=self._block_bytes,
            path=path,
            file_meta=file_meta,
            file_size=file_size,
        )


class _Writer:
    def __init__(
        self,
        *,
        proxy: ProxyServer,
        chunk_servers: Dict[str, ChunkServer],
        path: str,
        start_block: int,
        block_bytes: int,
    ) -> None:
        self._proxy = proxy
        self._chunk_servers = chunk_servers
        self._path = path
        self._next_block = start_block
        self._buffer = bytearray()
        self._block_bytes = block_bytes
        self._closed = False

    def append(self, data: bytes) -> None:
        self._ensure_open()
        if not data:
            return
        self._buffer.extend(data)
        while len(self._buffer) >= self._block_bytes:
            block = bytes(self._buffer[: self._block_bytes])
            self._proxy.store_block(self._path, self._next_block, block)
            del self._buffer[: self._block_bytes]
            self._next_block += 1

    def flush(self) -> None:
        self._ensure_open()
        if self._buffer:
            block = bytes(self._buffer)
            self._proxy.store_block(self._path, self._next_block, block)
            self._buffer.clear()
            self._next_block += 1

    def close(self) -> None:
        if self._closed:
            return
        self.flush()
        self._closed = True

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("writer already closed")


class _Reader:
    def __init__(
        self,
        *,
        proxy: ProxyServer,
        chunk_servers: Dict[str, ChunkServer],
        chunk_size: int,
        data_chunks: int,
        parity_chunks: int,
        block_bytes: int,
        path: str,
        file_meta,
        file_size: int,
    ) -> None:
        self._proxy = proxy
        self._chunk_servers = chunk_servers
        self._chunk_size = chunk_size
        self._data_chunks = data_chunks
        self._parity_chunks = parity_chunks
        self._block_bytes = block_bytes
        self._path = path
        self._file_meta = file_meta
        self._file_size = file_size
        self._closed = False

    def pread(self, offset: int, length: int) -> bytes:
        self._ensure_open()
        if offset < 0 or length < 0:
            raise ValueError("offset and length must be non-negative")
        if offset >= self._file_size or length == 0:
            return b""
        read_len = min(length, self._file_size - offset)
        remaining = read_len
        cursor = offset
        result = bytearray()
        while remaining > 0:
            block_index = cursor // self._block_bytes
            block_offset = cursor % self._block_bytes
            block = self._file_meta.blocks[block_index]
            block_bytes = self._read_block(block)
            slice_end = min(block_offset + remaining, len(block_bytes))
            result.extend(block_bytes[block_offset:slice_end])
            consumed = slice_end - block_offset
            remaining -= consumed
            cursor += consumed
        return bytes(result)

    def close(self) -> None:
        self._closed = True

    def _read_block(self, block) -> bytes:
        present = {}
        chunk_sizes = {}
        missing_index: Optional[int] = None
        for order in range(self._data_chunks):
            chunk_id = block.chunk_ids[order]
            chunk_meta = self._proxy.get_chunk_metadata(chunk_id)
            server_id = chunk_meta.servers[0]
            server = self._chunk_servers[server_id]
            try:
                payload = server.read_chunk_range(chunk_id, 0, self._chunk_size)
                present[order] = payload
                chunk_sizes[order] = chunk_meta.size
            except Exception:
                missing_index = order
        if missing_index is not None:
            parity_payload = None
            for order in range(self._data_chunks, self._data_chunks + self._parity_chunks):
                if order >= len(block.chunk_ids):
                    continue
                parity_meta = self._proxy.get_chunk_metadata(block.chunk_ids[order])
                server_id = parity_meta.servers[0]
                server = self._chunk_servers[server_id]
                try:
                    parity_payload = server.read_chunk_range(block.chunk_ids[order], 0, self._chunk_size)
                    break
                except Exception:
                    continue
            if parity_payload is None:
                raise IOError("unable to recover data chunk; parity unavailable")
            recovered = reconstruct_missing(present, parity_payload, self._data_chunks, missing_index)
            present[missing_index] = recovered
            chunk_meta = self._proxy.get_chunk_metadata(block.chunk_ids[missing_index])
            chunk_sizes[missing_index] = chunk_meta.size

        ordered = []
        for order in range(self._data_chunks):
            if order not in present:
                raise IOError("data chunk missing and unrecoverable")
            size = chunk_sizes.get(order, self._chunk_size)
            ordered.append(present[order][:size])
        return b"".join(ordered)

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("reader already closed")
