# settings and peer addresses from both cfg files
from dataclasses import dataclass

@dataclass
class Common:
    preferred: int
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
        return min(self.piece_size, self.size - index * self.piece_size)

@dataclass
#one peer row with seed as file
class PeerInfo:
    id: int
    host: str
    port: int
    seed: bool

def load(root):
    # one setting and val per line
    settings = {}
    for line in (root / 'Common.cfg').read_text().splitlines():
        if line.strip():
            name, value = line.split()
            settings[name] = value
    try:
        c = Common(
            int(settings['NumberOfPreferredNeighbors']),
            int(settings['UnchokingInterval']),
            int(settings['OptimisticUnchokingInterval']),
            settings['FileName'],
            int(settings['FileSize']),
            int(settings['PieceSize'])
        )
    except KeyError as error:
        raise ValueError(f'missing {error.args[0]} from Common.cfg')
    # make sure positive size and timer intervals
    if c.preferred < 0 or min(c.interval, c.optimistic, c.size, c.piece_size) <= 0:
        raise ValueError('Invalid common settings')
    # filename only
    if '/' in c.filename or '\\' in c.filename or c.filename in ('.', '..'):
        raise ValueError('filename must be simple')
    # cfg order for connecting to earlier peers
    peers = []
    for line in (root / 'PeerInfo.cfg').read_text().splitlines():
        if line.strip():
            number, host, port, seed = line.split()
            p = PeerInfo(int(number), host, int(port), seed == '1')
            if seed not in ('0', '1') or not 0 < p.id <= 0xffffffff or not 0 < p.port <= 65535:
                raise ValueError('Invalid peer settings')
            peers.append(p)
    # unique IDs and a starting seed (at least one)
    peer_ids = set()
    has_seed = False
    for peer in peers:
        peer_ids.add(peer.id)
        if peer.seed:
            has_seed = True
    if len(peer_ids) != len(peers) or not has_seed:
        raise ValueError('Non-unique peer id or missing file')
    return c, peers