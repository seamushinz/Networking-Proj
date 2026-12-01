# Networking Project

This is a fully completed version of the Networking Final Project. Every project requirement is succesfully implemented.

## Team

- Seamus Hinz - Built TCP listening and connection, ougoing messages and piece requests, and set up the peer logging system. Also wrote walkthrough part of report.
- Hong Ouyang - Implmented protocol including handshake, message framing, and reading from TCP, added functionality to save downloaded pieces and reconstruct the final file, and assisted with setup section of report.
- Brody Michaels - Implemented config loading, bitfield encoding and decoding, splitting up seed file, and docker support as well as various bugfixes.
- Tyler Summerville - Built incoming message handling system, ordering for connections, neighbor selection and choking functionality, and detecting and verifying when all peers are finished.

## Setup

Python 3.11 or newer, with no extra packages. The commands below use PowerShell. Docker Desktop is needed for the Docker run.

## Local demo

Before the first run on each computer, extract `project_config_file_large(1).zip`. Create `peer_1001` beside `README.MD` and copy `project_config_file_large/1001/tree.jpg` into it.

Run from the project folder:

    py -3 demo.py

The demo creates `demo_run`, copies the configs and starting file, then starts six peers on local addresses and ports. It prints `Download in progress...` while running, waits for all peers to exit and compares the finished files. Each run replaces `demo_run`.

Successful output ends with:

    PASS: all peers finished, exited, and have identical files.

## Config files

The root configs are from the supplied large sample. `Common.cfg` sets the filename, file size, piece size, neighbor count and selection intervals. Each row in `PeerInfo.cfg` has a peer ID, host, port and starting-file flag. A flag of 1 means the peer starts with the complete file.

The local demo changes addresses only in `demo_run/PeerInfo.cfg`. For separate machines, replace the supplied hostnames with reachable hostnames or IPs in the working configs. The Docker commands below use container names.

Each peer reads both config files and connects to the peers listed before it in `PeerInfo.cfg`.

## Start one peer

Create `working-folder` with both config files and a `peer_ID` folder for each peer using that directory. Put the complete file only in the configured seed folders. Use the exact filename from `Common.cfg`.

    py -3 peerProcess.py 1001 --data-root ./working-folder

This starts peer 1001 only. Start the other configured peers in file order. All peers keep serving until every configured peer has the complete file.

## Files and logs

`data_manager.py` stores file pieces and the completed file in `peer_ID` under the working directory. `peer_logging.py` writes timestamped events to `log_peer_ID.log` in that directory. The local demo also saves each peer's console output in `demo_run/console_peer_ID.txt`.

## Docker demo

Docker Desktop needs to be running with Linux containers. Run these commands from the project folder in the same PowerShell window.

This uses the supplied large ZIP: six peers, one starting seed, 24,301,474 bytes and 16,384-byte pieces.

### Setup

**1. Build the image and create the network.**

```powershell
$ErrorActionPreference = 'Stop'
docker build -t networking-project:demo .
if ($LASTEXITCODE -ne 0) { throw 'Build failed' }
docker network create networking-project
if ($LASTEXITCODE -ne 0) { throw 'Network setup failed' }
```

**2. Create the peer folders.**

Enter the full ZIP path without quotes at the prompt. Only peer 1001 starts with the file.

```powershell
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$runRoot = Join-Path (Get-Location).Path "containers_run-$stamp"
$inputRoot = Join-Path (Get-Location).Path "deployment_inputs-$stamp"
$zip = Read-Host 'Path to project_config_file_large(1).zip'
Expand-Archive -LiteralPath $zip -DestinationPath $inputRoot
$sample = "$inputRoot/project_config_file_large"

$peerRows = foreach ($line in Get-Content "$sample/PeerInfo.cfg") {
    if ($line.Trim()) {
        $fields = $line.Trim() -split '\s+'
        "$($fields[0]) np$($fields[0]) $($fields[2]) $($fields[3])"
    }
}
foreach ($id in 1001..1006) {
    $peerDir = "$runRoot/$id"
    New-Item -ItemType Directory -Path "$peerDir/peer_$id" -Force | Out-Null
    Copy-Item "$sample/Common.cfg" "$peerDir/Common.cfg"
    $peerRows | Set-Content "$peerDir/PeerInfo.cfg" -Encoding ascii
}
Copy-Item "$sample/1001/tree.jpg" "$runRoot/1001/peer_1001/tree.jpg"
```

`Common.cfg` stays unchanged. Each copied `PeerInfo.cfg` uses container names for the hosts.

### Run

**3. Start the peers in config order.**

```powershell
foreach ($id in 1001..1006) {
    $peerDir = (Resolve-Path "$runRoot/$id").Path
    docker run -d --name "np$id" --network networking-project `
        --mount "type=bind,source=$peerDir,target=/work" --workdir /work `
        networking-project:demo "$id" --data-root /work
    if ($LASTEXITCODE -ne 0) { throw "Peer $id did not start" }
    Start-Sleep -Milliseconds 250
}
docker network inspect networking-project
```

**4. Wait for all peers to finish.**

```powershell
docker wait np1001 np1002 np1003 np1004 np1005 np1006
```

A successful run prints six zeros. Other exit codes mean a peer failed. If it hangs, press Ctrl+C and check `docker logs np1001`, changing the ID as needed.

**5. Compare the finished files.**

```powershell
$expected = (Get-FileHash "$sample/1001/tree.jpg" -Algorithm SHA256).Hash
foreach ($id in 1001..1006) {
    $actual = (Get-FileHash "$runRoot/$id/peer_$id/tree.jpg" -Algorithm SHA256).Hash
    if ($actual -ne $expected) { throw "Peer $id file does not match" }
    "Peer ${id}: file hash matches"
}
```

**6. Logs**

Each numbered folder under `$runRoot` contains `log_peer_ID.log`. It records connections, neighbor selection, choke and unchoke events, interest, HAVE messages, piece downloads and completion. `docker logs np1001` shows console output for peer 1001.

### Cleanup

**7. Remove the stopped containers and network.**

```powershell
docker rm np1001 np1002 np1003 np1004 np1005 np1006
docker network rm networking-project
```

The downloaded files and logs stay in `$runRoot`. Cleanup frees the container and network names for the next run. If a run failed, stop any remaining containers in Docker Desktop before cleanup.

# How it Works / Implementation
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

# AI Usage
AI was used lightly to help with figuring out how to handle connections in Python as well as assisting with setting up our Docker demo. It did not write any large portions of our code, and during development we used it only to help with figuring out any issues we ran into or if we were on the right track with our implementation. Our code has been commented and documented to show our understanding of the project and how it works.
