# Networking Project
This is a peer-to-peer file sharing application that lets users share files with each other over a network. The application is built using Python and utilizes sockets for communication between peers.

# How to Run

**Local demo:**
1. Place `tree.jpg` in `peer_1001/` (create it if it does not exist)
2. Run ``python3 demo.py``

**Docker version**

//TODO

# How it Works
1. Each peer reads their `Common.cfg` for their file and timing settings and `PeerInfo.cfg` for IDs of each peer, listening port, and whether it starts with the full file (`config.py - config.load()`). They then initialize their own storage for file pieces (`data_manager.py - DataManager.prepare()`). A seed splits the original file into chunks, and all other peers start with an empty piece set.
2. Each peer can then establish TCP connections to connect to other peers above themselves as ordered in `PeerInfo.cfg` (`Peer.start()`), which creates the full peer-to-peer network (`Peer.connect()`).
3. From this TCP connection, a 32-byte handshake is exchanged to identify peers (`protocol.py - parse_handshake()`)
4. Connected peers then exchange bitfields that show which pieces they have. Each bit is one piece, `0` meaning they do not have it, `1` meaning they have it (`peer.py - Peer.handle()` `Peer.connection()`).
5. If a peer sees that its connected peer has any pieces that it needs by reading its bitfield, it will send `INTERESTED` to it. If the requester is selected, the peer with the piece will then send `UNCHOKE` so that the requester can being sending `REQUEST` messages for the piece(s) it needs, one at a time. Thge peer with the piece will send `UNCHOKE` only during its regular 5-second selection or its 10-second optimistic selection.
	- During the regular 5-second selection interval (which is configurable from `Common.cfg`), a peer can choose up to 3 interested neighbors to serve. If it is still downloading its file, it will favor the peers it has received the most bytes from during the last interval, otherwise it will choose randomly among interested neighbors (`peer.py - Peer.choose_preferred()`)
	- During the 10-second optimistic selection interval (also configurable from `Common.cfg`) it will additionally look for a random interested neighbor that it is currently choking and unchokes it. (`peer.py - Peer.choose_optimistic()`)
6. Once the peer recieves and stores the new piece from the peer it requested from (`data_manager.py - DataManager.put()`), it will message all connected neighbors `HAVE` with the index of the piece it just received in order to keep all peers in sync and informed of what data is available where (`peer.py - Peer.handle()`).
7. Once a peer has all pieces, it will read the chunk files in index order and write out the finished `tree.jpg` in its `peer_[id]/` directory (`data_manager.py - DataManager.assemble()`).
8. Each peer will keep sharing their pieces until it knows that every peer has the full file from their bitfields and `HAVE` messages (`Peer.check_complete()`). `demo.py` then checks the files' SHA-256 hashes after all peer process are finished against the original seed for each peer to ensure they have been downloaded correctly when running the local demo.

# Team Members
Seamus Hinz, Hong Ouyang, Brody Michaels, Tyler Summerville

Python 3.11+