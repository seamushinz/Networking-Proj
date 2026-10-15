# Peer logic will run here

from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from pathlib import Path

from config import load
from data_manager import DataManager
from peer_logging import PeerLogger
from protocol import Type, U32, encode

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

# encodes a message into bytes to send over network and writes to neighbor's connection
def send(n: Neighbor, kind: Type, payload :bytes = b''):
    message = encode(kind, payload) #kind could be types
    n.writer.write(message)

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
        self.neighbors = {}
        self.reserved = {}

    async def start(self) -> None:
        self.running = True

    async def stop(self) -> None:
        self.running = False
        self.log.close()

    #stores the chunk in this peer using the data manager class to be assembled later into output file
    def store_chunk(self, file_id: str, chunk_id: int, data: bytes) -> bool:
        return self.data.put(file_id, chunk_id, data)

    # loads a chunk from a file on disk
    def load_chunk(self, file_id: str, chunk_id: int) -> bytes:
        return self.data.read_chunk(file_id, chunk_id)

    # checks whether the neighbor has at least one piece we want
    def interest(self, n):
        wants = False
        for index in n.pieces:
            if index not in self.data.have:
                wants = True
                break

        # only send when our interest changes to not spam messages
        if wants != n.our_interest:
            if wants:
                send(n, Type.INTERESTED)
            else:
                send(n, Type.NOT_INTERESTED)

            n.our_interest = wants


    # request a piece from this neighbor
    def request(self, n):
        # if we're choked, don't request
        if n.choked:
            return

        # don't ask for another piece if we're already waiting on a piece from them, AKA pending not empty
        if n.pending is not None:
            return

        if self.data.complete:
            return

        # pieces the neighbor has that we don't have and haven't req from another neighbor
        choices = []
        for index in n.pieces:
            if index in self.data.have:
                continue
            if index in self.reserved:
                continue
            choices.append(index)

        if not choices:
            return

        # pick a random option to request
        index = random.choice(choices)
        self.reserved[index] = n.id
        n.pending = (index, time.monotonic()) #note the start time
        send(n, Type.REQUEST, U32.pack(index))