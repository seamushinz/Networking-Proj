# Peer logic will run here

from __future__ import annotations

from pathlib import Path

from data_manager import DataManager

class Peer:
    def __init__(self, peer_id: str, data_root: Path | str = "data") -> None:
        if not peer_id:
            raise ValueError("peer_id is required")
        self.peer_id = peer_id
        self.data = DataManager(data_root, peer_id)
        self.running = False

    async def start(self) -> None:
        self.running = True

    async def stop(self) -> None:
        self.running = False

    def store_chunk(self, file_id: str, chunk_id: int, data: bytes) -> Path:
        return self.data.save_chunk(file_id, chunk_id, data)

    def load_chunk(self, file_id: str, chunk_id: int) -> bytes:
        return self.data.read_chunk(file_id, chunk_id)


