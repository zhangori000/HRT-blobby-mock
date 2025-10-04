from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import PurePosixPath
from threading import RLock
from typing import Dict, Iterable, List


@dataclass
class ChunkMetadata:
    chunk_id: str
    size: int
    servers: List[str]
    block_index: int
    order: int
    is_parity: bool = False


@dataclass
class BlockMetadata:
    block_id: str
    index: int
    chunk_ids: List[str] = field(default_factory=list)


@dataclass
class FileMetadata:
    path: str
    blocks: List[BlockMetadata] = field(default_factory=list)
    size: int = 0


class MetadataStore:
    """In-memory metadata database that mimics the FoundationDB-backed store."""

    def __init__(self) -> None:
        self._directories: Dict[str, List[str]] = {"/": []}
        self._files: Dict[str, FileMetadata] = {}
        self._chunks: Dict[str, ChunkMetadata] = {}
        self._chunk_to_file: Dict[str, str] = {}
        self._lock = RLock()

    def mkdir(self, path: str) -> None:
        norm = self._normalize_dir(path)
        with self._lock:
            if norm in self._directories:
                return
            parent = self._normalize_dir(str(PurePosixPath(norm).parent))
            if parent not in self._directories:
                raise FileNotFoundError(f"parent directory {parent} missing")
            self._directories[parent].append(norm)
            self._directories[norm] = []

    def rmdir(self, path: str) -> None:
        norm = self._normalize_dir(path)
        with self._lock:
            if norm == "/":
                raise PermissionError("cannot remove root directory")
            if norm not in self._directories:
                raise FileNotFoundError(norm)
            if self._directories[norm]:
                raise OSError("directory not empty")
            if any(self._parent_dir(file_path) == norm for file_path in self._files):
                raise OSError("directory not empty")
            parent = self._normalize_dir(str(PurePosixPath(norm).parent))
            self._directories[parent] = [d for d in self._directories[parent] if d != norm]
            del self._directories[norm]

    def list(self, path: str) -> List[str]:
        norm = self._normalize_dir(path)
        with self._lock:
            if norm in self._directories:
                child_dirs = self._directories[norm]
                child_files = [p for p in self._files if self._parent_dir(p) == norm]
                return sorted(child_dirs + child_files)
            norm_file = self._normalize_file(path)
            if norm_file in self._files:
                return [norm_file]
            raise FileNotFoundError(path)

    def create_file(self, path: str) -> None:
        norm = self._normalize_file(path)
        parent = self._parent_dir(norm)
        with self._lock:
            if parent not in self._directories:
                raise FileNotFoundError(f"parent directory {parent} missing")
            if norm in self._files:
                raise FileExistsError(norm)
            self._files[norm] = FileMetadata(path=norm)

    def delete_file(self, path: str) -> None:
        norm = self._normalize_file(path)
        with self._lock:
            if norm not in self._files:
                raise FileNotFoundError(norm)
            file_meta = self._files.pop(norm)
            for block in file_meta.blocks:
                for chunk_id in block.chunk_ids:
                    self._chunks.pop(chunk_id, None)
                    self._chunk_to_file.pop(chunk_id, None)

    def record_chunks(
        self,
        path: str,
        block: BlockMetadata,
        chunks: List[ChunkMetadata],
        bytes_appended: int,
    ) -> None:
        norm = self._normalize_file(path)
        with self._lock:
            if norm not in self._files:
                raise FileNotFoundError(norm)
            file_entry = self._files[norm]
            file_entry.blocks.append(block)
            file_entry.size += bytes_appended
            for chunk in chunks:
                self._chunks[chunk.chunk_id] = chunk
                self._chunk_to_file[chunk.chunk_id] = norm

    def get_file(self, path: str) -> FileMetadata:
        norm = self._normalize_file(path)
        with self._lock:
            if norm not in self._files:
                raise FileNotFoundError(norm)
            return self._files[norm]

    def get_chunk(self, chunk_id: str) -> ChunkMetadata:
        with self._lock:
            if chunk_id not in self._chunks:
                raise KeyError(chunk_id)
            return self._chunks[chunk_id]

    def iter_chunk_ids(self) -> Iterable[str]:
        with self._lock:
            return list(self._chunks.keys())

    def get_chunk_owner(self, chunk_id: str) -> str:
        with self._lock:
            return self._chunk_to_file[chunk_id]

    def update_chunk_servers(self, chunk_id: str, servers: List[str]) -> None:
        with self._lock:
            if chunk_id not in self._chunks:
                raise KeyError(chunk_id)
            self._chunks[chunk_id].servers = list(servers)

    @staticmethod
    def _normalize_dir(path: str) -> str:
        if not path:
            return "/"
        posix = str(PurePosixPath(path))
        if not posix.startswith("/"):
            posix = "/" + posix
        if not posix.endswith("/"):
            posix += "/"
        return posix

    @staticmethod
    def _normalize_file(path: str) -> str:
        posix = str(PurePosixPath(path))
        if not posix.startswith("/"):
            posix = "/" + posix
        return posix

    @staticmethod
    def _parent_dir(path: str) -> str:
        parent = str(PurePosixPath(path).parent)
        if parent == "":
            parent = "/"
        if not parent.startswith("/"):
            parent = "/" + parent
        if not parent.endswith("/"):
            parent += "/"
        return parent
