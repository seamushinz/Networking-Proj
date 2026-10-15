# Peer logic will run here

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from config import load
from data_manager import DataManager
from peer_logging import PeerLogger

@dataclass
class Neighbor:
    id: int
    writer: object
    pieces: set = field(default_factory=set)
    # interested: neighbor needs pieces; our_interest: last sent state
    interested: bool = False
    our_interest: object = None
    # if choked, we can't download from this neighbor
    choked: bool = True
    # if choking, we can't upload to this neighbor
    choking: bool = True
    # pending = (piece index, request time), or None
    pending: object = None
    # bytes received during this selection interval
    downloaded: int = 0

class Peer:
    def __init__(self, peer_id: str, data_root: Path | str = ".") -> None:
        if not peer_id:
            raise ValueError("peer_id is required")
        self.peer_id = str(peer_id)
        self.bind = '0.0.0.0'

        root = Path(data_root).resolve()
        config, infos = load(root)
        info = None
        for entry in infos:
            if entry.id == int(peer_id):
                info = entry
                break
        if info is None:
            raise ValueError('Peer ID is not in PeerInfo.cfg')

        self.data = DataManager(root, self.peer_id)
        self.data.prepare(config, info.seed)
        self.running = False
        self.log = PeerLogger(root, int(peer_id))

    async def start(self) -> None:
        self.running = True

    async def stop(self) -> None:
        self.running = False
        self.log.close()

    def store_chunk(self, file_id: str, chunk_id: int, data: bytes) -> Path:
        return self.data.put(file_id, chunk_id, data)

    def load_chunk(self, file_id: str, chunk_id: int) -> bytes:
        return self.data.read_chunk(file_id, chunk_id)
