from __future__ import annotations

from blobby_mock.cluster import BlobbyCluster, ChunkServerConfig
from blobby_mock.prober import Prober
from blobby_mock.repair import RepairService


def main() -> None:
    cluster = BlobbyCluster(
        servers=[
            ChunkServerConfig("cs-a", "rack-a"),
            ChunkServerConfig("cs-b", "rack-b"),
            ChunkServerConfig("cs-c", "rack-c"),
        ],
        chunk_size=256 * 1024,
        data_chunks=2,
        parity_chunks=1,
    )
    client = cluster.create_client()
    client.mkdir("/datasets")

    writer = client.create("/datasets/intro.bin")
    writer.append(b"Hello from Blobby mock! " * 32)
    writer.close()

    reader = client.open("/datasets/intro.bin")
    sample = reader.pread(0, 64)
    reader.close()
    print(f"Read sample: {sample!r}")

    file_meta = cluster.metadata.get_file("/datasets/intro.bin")
    first_chunk_id = file_meta.blocks[0].chunk_ids[0]
    original_server = cluster.metadata.get_chunk(first_chunk_id).servers[0]
    failed_server = cluster.chunk_servers[original_server]
    failed_server.healthy = False
    failed_server.remove_chunk(first_chunk_id)
    print(f"Simulated failure on {original_server}, chunk {first_chunk_id}")

    reader = client.open("/datasets/intro.bin")
    data_after_failure = reader.pread(0, file_meta.size)
    reader.close()
    print(f"Data still readable (length {len(data_after_failure)})")

    repair = RepairService(
        metadata=cluster.metadata,
        chunk_servers=cluster.chunk_servers,
        proxy=cluster.proxy,
        copysets=cluster.copysets,
    )
    repaired = repair.run_until_stable()
    print(f"Repair service relocated chunks: {repaired}")

    for server_id, server in cluster.chunk_servers.items():
        server.healthy = True

    prober = Prober(client)
    results = prober.measure(b"01234567" * 1024, iterations=5)
    print(f"Synthetic prober latencies: {results}")


if __name__ == "__main__":
    main()
