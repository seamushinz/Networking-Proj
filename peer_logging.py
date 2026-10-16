import logging
import asyncio
# helper for logging all events
# to be used in peer process to maintain consistency across logging
class PeerLogger:
    # create file handler, timestamp format, and logger
    def __init__(self,root,peer_id):
        self.peer_id = peer_id
        self.path = root / f"log_peer_{peer_id}.log"
        self.logger = logging.getLogger(f"peer.{self.peer_id}")
        self.logger.setLevel(logging.INFO)
        self.logger.propagate = False

        self.handler = logging.FileHandler(self.path, mode="w")

        # sets up a consistent format for all logging messages, prepended with the time
        formatter = logging.Formatter(
            "[%(asctime)s]: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )

        self.handler.setFormatter(formatter)
        self.logger.addHandler(self.handler)

    def _write(self, message):
        self.logger.info(f"Peer {self.peer_id} {message}")

    def connected_to(self, other_id):
        self._write(f"makes a connection to Peer {other_id}.")

    def connected_from(self, other_id):
        self._write(f"is connected from Peer {other_id}.")

    def preferred_changed(self, peer_ids):
        ids = ','.join(map(str, sorted(peer_ids)))
        self._write(f"has the preferred neighbors {ids}.")

    def optimistic_changed(self, other_id):
        self._write(f"has the optimistically unchoked neighbor {other_id}.")

    def unchoked_by(self, other_id):
        self._write(f"is unchoked by {other_id}.")

    def choked_by(self, other_id):
        self._write(f"is choked by {other_id}.")

    def received_have(self, other_id, index):
        self._write(f"received the 'have' message from {other_id} for the piece {index}.")

    def received_interested(self, other_id):
        self._write(f"received the 'interested' message from {other_id}.")

    def received_not_interested(self, other_id):
        self._write(f"received the 'not interested' message from {other_id}.")

    def piece_downloaded(self, other_id, index, count):
        self._write(f"has downloaded the piece {index} from {other_id}. Now the number of pieces it has is {count}.")

    def download_complete(self):
        self._write("has downloaded the complete file.")

    def server_opened(self, port: int):
        self._write(f'listening on port {port}.')

    def message(self, text):
        self._write(text)

    def close(self):
        self.logger.removeHandler(self.handler)
        self.handler.close()
