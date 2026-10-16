
# Peer logic will run here

from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field
from pathlib import Path

from config import load
from data_manager import DataManager
from peer_logging import PeerLogger
from protocol import (
    Type, U32, encode, unpack_bits, pack_bits,
    handshake, parse_handshake, receive
)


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
    # tracks the first message after handshake
    first: bool = True


class Peer:
    def __init__(self, peer_id: str, data_root: Path | str = ".") -> None:
        if not peer_id:
            raise ValueError("peer_id is required")

        self.peer_id = str(peer_id)
        self.id = int(peer_id)
        self.bind = '0.0.0.0'

        root = Path(data_root).resolve()
        config, infos = load(root)
        self.config = config

        info = None
        for entry in infos:
            if entry.id == self.id:
                info = entry
                break

        if info is None:
            raise ValueError('Peer ID is not in PeerInfo.cfg')

        self.info = info # this peer's config
        self.infos = infos # all peer configs in file order
        self.order = [entry.id for entry in infos]

        self.data = DataManager(root, self.peer_id)
        self.data.prepare(config, info.seed)
        self.running = False
        self.log = PeerLogger(root, self.id)
        self.neighbors = {}
        self.reserved = {}
        self.known_complete = set()
        self.preferred = set()
        self.optimistic = None
        self.done = asyncio.Event()
        self.server = None
        self.connections = [] # open connections, must close when done

    async def start(self) -> None:
        # open the server on this peer's assigned port
        self.server = await asyncio.start_server(
            self.accept, self.bind, self.info.port
        )
        self.running = True
        self.log.server_opened(self.info.port)

        # go through peerinfo cfg until we reach ourself
        for info in self.infos:
            if info.id == self.id:
                break
            await self.connect(info)

    # accept a connection to us
    def accept(self, reader, writer):
        self.connections.append(writer) # save writer so we can close it later

    # retry before startup or after a dropped connection
    async def connect(self, info):
        while not self.done.is_set():
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(info.host, info.port), 5
                )
                await self.connection(reader, writer, info.id)
            except (OSError, asyncio.TimeoutError):
                pass

            if not self.done.is_set():
                await asyncio.sleep(1)

    # close off new connections and close existing connections
    async def stop(self) -> None:
        self.running = False
        self.done.set()

        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

        # close off all senders
        for writer in self.connections:
            writer.close()

        for writer in self.connections:
            try:
                await writer.wait_closed()
            except OSError:
                pass

        self.connections.clear()
        self.log.close()

    # stores the chunk in this peer using the data manager class to be assembled later into output file
    def store_chunk(self, file_id: str, chunk_id: int, data: bytes) -> bool:
        return self.data.put(file_id, chunk_id, data)

    # loads a chunk from a file on disk
    def load_chunk(self, file_id: str, chunk_id: int) -> bytes:
        return self.data.read_chunk(file_id, chunk_id)

    # encodes a message into bytes and sends it to a neighbor
    def send(self, n, kind, payload=b''):
        n.writer.write(encode(kind, payload))

    # clears the pending request from a neighbor
    def release(self, n):
        if n.pending is not None:
            index, _ = n.pending

            # release only this neighbor's reservation
            if self.reserved.get(index) == n.id:
                del self.reserved[index]

            n.pending = None

    # checks whether the neighbor has at least one piece we want
    def interest(self, n):
        wants = bool(n.pieces - self.data.have)

        # only send when our interest changes
        if wants != n.our_interest:
            self.send(n, Type.INTERESTED if wants else Type.NOT_INTERESTED)
            n.our_interest = wants

    # request a piece from this neighbor
    def request(self, n):
        # don't request if choked, waiting, or complete
        if n.choked or n.pending is not None or self.data.complete:
            return

        # pieces the neighbor has that we don't have and haven't requested
        choices = n.pieces - self.data.have - self.reserved.keys()

        # pick a random option to request
        if choices:
            index = random.choice(tuple(choices))
            self.reserved[index] = n.id
            n.pending = (index, time.monotonic())
            self.send(n, Type.REQUEST, U32.pack(index))

    # update interest and requests for all neighbors
    def refresh(self):
        for n in self.neighbors.values():
            self.interest(n)
            self.request(n)

    # check if all peers are finished
    def check_complete(self):
        pass

    # read and validate a piece index
    def index(self, payload):
        i = U32.unpack(payload[:4])[0]
        self.config.length(i)
        return i

    # process incoming messages from a neighbor
    def handle(self, n, kind, payload):
        if kind == Type.BITFIELD:
            # bitfield only allowed as first message
            if not n.first:
                raise ValueError('Bitfield must be the first message')

            n.pieces = unpack_bits(payload, self.config.count)
            self.interest(n)

        elif kind == Type.HAVE:
            # neighbor has a new piece
            i = self.index(payload)
            n.pieces.add(i)
            self.log.received_have(n.id, i)
            self.interest(n)

        elif kind == Type.INTERESTED:
            # neighbor wants our pieces
            n.interested = True
            self.log.received_interested(n.id)

        elif kind == Type.NOT_INTERESTED:
            # neighbor no longer wants our pieces
            n.interested = False
            self.log.received_not_interested(n.id)

        elif kind == Type.CHOKE:
            # neighbor stopped allowing downloads
            n.choked = True
            self.release(n)
            self.log.choked_by(n.id)
            self.refresh()

        elif kind == Type.UNCHOKE:
            # neighbor allows downloads again
            n.choked = False
            self.log.unchoked_by(n.id)

        elif kind == Type.REQUEST:
            # send requested piece if allowed
            i = self.index(payload)

            if not n.choking and i in self.data.have:
                self.send(
                    n,
                    Type.PIECE,
                    U32.pack(i) + self.load_chunk(self.config.filename, i)
                )

        elif kind == Type.PIECE:
            # process received piece
            i = self.index(payload)

            # clear matching pending request
            if n.pending is not None and n.pending[0] == i:
                self.release(n)

            # store piece if we don't already have it
            if self.store_chunk(self.config.filename, i, payload[4:]):
                n.downloaded += len(payload) - 4
                self.log.piece_downloaded(n.id, i, len(self.data.have))

                # tell all neighbors we have this piece
                for other in self.neighbors.values():
                    self.send(other, Type.HAVE, U32.pack(i))

                if self.data.complete:
                    self.log.download_complete()

                self.refresh()

        # first message has now been processed
        n.first = False

        # track neighbors that have all pieces
        if len(n.pieces) == self.config.count:
            self.known_complete.add(n.id)

        # request another piece if possible
        self.request(n)
        self.check_complete()

    # handshake at both ends, followed by bitfields
    async def connection(self, reader, writer, expected=None):
        n = None

        try:
            writer.write(handshake(self.id))
            await writer.drain()

            raw = await asyncio.wait_for(reader.readexactly(32), 10)
            other = parse_handshake(raw)

            if other not in self.order or other == self.id:
                raise ValueError('Unknown or self peer')

            # reply ID matched to the outgoing destination
            if expected is not None and other != expected:
                raise ValueError('Handshake peer ID does not match destination')

            # incoming connections only from later cfg entries
            if expected is None and self.order.index(other) <= self.order.index(self.id):
                raise ValueError('Incoming peer violates configured connection order')

            if other in self.neighbors:
                raise ValueError('Duplicate connection')

            n = Neighbor(other, writer)
            self.send(n, Type.BITFIELD, pack_bits(self.data.have, self.config.count))
            self.neighbors[other] = n

            if expected is not None:
                self.log.connected_to(other)
            else:
                self.log.connected_from(other)

            # room for the larger of a piece or bitfield message
            maximum = max(
                5 + self.config.piece_size,
                1 + (self.config.count + 7) // 8
            )

            while True:
                kind, payload = await receive(reader, maximum)
                self.handle(n, kind, payload)
                await writer.drain()

        except (OSError, asyncio.IncompleteReadError, ValueError, asyncio.TimeoutError) as exc:
            if not self.done.is_set():
                self.log.message(f'connection ended: {exc!r}.')

        finally:
            # old connection cleanup without removing a replacement
            if n is not None and self.neighbors.get(n.id) is n:
                self.release(n)
                del self.neighbors[n.id]
                self.preferred.discard(n.id)

                if self.optimistic == n.id:
                    self.optimistic = None

                self.refresh()

            writer.close()

            try:
                await asyncio.wait_for(writer.wait_closed(), 2)
            except (OSError, asyncio.TimeoutError):
                pass

    # uploads limited to preferred and optimistic neighbors
    def apply_choking(self):
        pass
