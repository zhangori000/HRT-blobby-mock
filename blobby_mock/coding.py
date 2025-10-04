from __future__ import annotations

from typing import Dict, List


def generate_parity(data_chunks: List[bytes], parity_chunks: int) -> List[bytes]:
    if parity_chunks == 0:
        return []
    if parity_chunks > 1:
        raise NotImplementedError("mock implementation supports a single parity chunk")
    if not data_chunks:
        return [b""]
    length = max(len(chunk) for chunk in data_chunks)
    padded = [chunk.ljust(length, b"\x00") for chunk in data_chunks]
    parity = bytearray(length)
    for chunk in padded:
        for idx, value in enumerate(chunk):
            parity[idx] ^= value
    return [bytes(parity)]


def reconstruct_missing(
    present_chunks: Dict[int, bytes],
    parity_chunk: bytes,
    total_chunks: int,
    missing_index: int,
) -> bytes:
    if total_chunks - 1 != len(present_chunks):
        raise ValueError("present chunk count does not match expectation")
    result = bytearray(parity_chunk)
    for chunk in present_chunks.values():
        for idx, value in enumerate(chunk):
            result[idx] ^= value
    return bytes(result)
