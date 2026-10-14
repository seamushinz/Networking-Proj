import logging
import asyncio
# helper for logging all events
class PeerLogger:
    # create file handler, timestamp format, and logger
    def __init__(self,root,peer_id):
        self.peer_id = peer_id
        self.path = root / f"log_peer_{peer_id}.log"
        self.logger = logging.getLogger(f"peer.{self.peer_id}")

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
        pass

    def connected_to(self, other_id):
        pass

    def connected_from(self, other_id):
        pass

    def preferred_changed(self, peer_ids):
        # format IDs as a sorted comma-separated list
        pass

    def optimistic_changed(self, other_id):
        pass

    def unchoked_by(self, other_id):
        pass

    def choked_by(self, other_id):
        pass

    def received_have(self, other_id, index):
        pass

    def received_interested(self, other_id):
        pass

    def received_not_interested(self, other_id):
        pass

    def piece_downloaded(self, other_id, index, count):
        # count is number of pieces owned after saving this piece
        pass

    def download_complete(self):
        pass

    def message(self, text):
        self._write(text)

    def close(self):
        self.logger.removeHandler(self.handler)
        self.handler.close()