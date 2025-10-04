from __future__ import annotations

import time
from pathlib import PurePosixPath
from typing import Dict

from .client import BlobbyClient


class Prober:
    """Synthetic workload generator that captures basic latency stats."""

    def __init__(self, client: BlobbyClient, path: str = "/prober/test.bin") -> None:
        self.client = client
        self.path = path
        directory = str(PurePosixPath(path).parent)
        if directory and directory != ".":
            self.client.mkdir(directory)

    def warmup(self) -> None:
        try:
            self.client.rm(self.path)
        except FileNotFoundError:
            pass
        writer = self.client.create(self.path)
        writer.append(b"warmup")
        writer.close()

    def measure(self, payload: bytes, iterations: int = 3) -> Dict[str, float]:
        results = {"write_ms": [], "read_ms": []}
        for _ in range(iterations):
            try:
                self.client.rm(self.path)
            except FileNotFoundError:
                pass
            writer = self.client.create(self.path)
            start = time.perf_counter()
            writer.append(payload)
            writer.close()
            results["write_ms"].append((time.perf_counter() - start) * 1000)
            reader = self.client.open(self.path)
            start = time.perf_counter()
            reader.pread(0, len(payload))
            reader.close()
            results["read_ms"].append((time.perf_counter() - start) * 1000)
        return {
            "write_ms": sum(results["write_ms"]) / len(results["write_ms"]),
            "read_ms": sum(results["read_ms"]) / len(results["read_ms"]),
        }

__all__ = ["Prober"]
