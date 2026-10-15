import struct
from enum import IntEnum

U32 = struct.Struct('!I')
HEADER = b'P2PFILESHARINGPROJ'

class Type(IntEnum):
    CHOKE = 0
    UNCHOKE = 1
    INTERESTED = 2
    NOT_INTERESTED = 3
    HAVE = 4
    BITFIELD = 5
    REQUEST = 6
    PIECE = 7

# Make handshake
def handshake(peer_id):
    return HEADER + bytes(10) + U32.pack(peer_id)

# Checks handshake
def parse_handshake(data):
    if len(data) != 32 or data[:28] != HEADER + bytes(10):
        raise ValueError('Invalid handshake')
    return U32.unpack(data[28:])[0]
