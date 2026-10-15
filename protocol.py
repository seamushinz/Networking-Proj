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

# highest bit first in byte
def pack_bits(pieces, count):
    # round up so enough bytes for flags
    data = bytearray((count + 7) // 8)
    for index in pieces:
        byte_index = index // 8
        bit_position = 7 - index % 8
        data[byte_index] |= 1 << bit_position
    return bytes(data)

def unpack_bits(data, count):
    # no padding in unused low bits
    spare = (-count) % 8
    if len(data) != (count + 7) // 8:
        raise ValueError('Invalid bitfield length/padding')
    if spare and data[-1] & ((1 << spare) - 1):
        raise ValueError('Invalid bitfield length/padding')
    pieces = set()
    for index in range(count):
        byte_index = index // 8
        bit_position = 7 - index % 8
        if data[byte_index] & (1 << bit_position):
            pieces.add(index)
    return pieces
