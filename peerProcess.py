# start peer
import argparse
import asyncio
from pathlib import Path
from peer import Peer

# start script


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Start a local peer")
    parser.add_argument("peer_id", help="unique identifier for this peer")
    parser.add_argument(
        "--data-root",
        type=Path,
        default=Path("data"),
        help="directory used for peer-local chunks",
    )
    return parser.parse_args()


async def run_peer(peer: Peer) -> None:
    await peer.start()
    try:
        await asyncio.Event().wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        await peer.stop()


def main() -> None:
    args = parse_args()
    peer = Peer(args.peer_id, args.data_root)
    asyncio.run(run_peer(peer))


if __name__ == "__main__":
    main()
if __name__ == '__main__':
    print("hi")