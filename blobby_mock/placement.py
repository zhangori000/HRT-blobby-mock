from __future__ import annotations

import hashlib
from typing import Dict, Iterable, List, Sequence


class CopysetManager:
    """Simple copyset selector based on deterministic hashing."""

    def __init__(self, copysets: Sequence[Sequence[str]]) -> None:
        if not copysets:
            raise ValueError("copysets must not be empty")
        self._copysets: List[List[str]] = [list(group) for group in copysets]
        self._normalize()

    def choose(self, key: str) -> List[str]:
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        bucket = int.from_bytes(digest[:4], "big") % len(self._copysets)
        return list(self._copysets[bucket])

    def _normalize(self) -> None:
        seen = set()
        normalized = []
        for group in self._copysets:
            unique = tuple(sorted(group))
            if len(unique) != len(group):
                raise ValueError("copyset contains duplicate servers")
            if unique in seen:
                continue
            seen.add(unique)
            normalized.append(list(unique))
        if not normalized:
            raise ValueError("no unique copysets defined")
        self._copysets = normalized

    @property
    def copysets(self) -> List[List[str]]:
        return list(self._copysets)
