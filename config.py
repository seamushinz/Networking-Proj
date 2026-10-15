# settings and peer addresses from both cfg files
from dataclasses import dataclass

@dataclass
class Common:
    preffered: int
    interval: int
    optimistic: int
    filename: str
    size: int
    piece_size: int

    #round up
    @property
    def count(self):
        return (self.size + self.piece_size - 1) // self.piece_size

    # last piece size plus leftover bytes
    def length(self, index):
        if not 0 <= index < self.count:
            raise ValueError("Invalid piece index")
        return min(self.piece_size, self.count - index * self.piece_size)

    @dataclass
    #one peer row with seed as file
    class PeerInfo:
        id: int
        host: str
        port: int
        seed: bool

    def load(root):
        raise NotImplementedError('todo')