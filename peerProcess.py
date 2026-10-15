# start peer
import argparse
import asyncio
from pathlib import Path
from peer import Peer

# start script

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Start a local peer")
    parser.add_argument("peer_id", type=int, help="unique identifier for this peer")
    parser.add_argument(
        "--data-root",
        type=Path,
        default=Path("."),
        help="directory containing the cfg files and peer folders",
    )
    return parser.parse_args()


async def run_peer(peer: Peer) -> None:
    try:
        await peer.start()
        await asyncio.Event().wait()
    finally:
        await peer.stop()


def main() -> None:
    args = parse_args()
    try:
        peer = Peer(args.peer_id, args.data_root)
        asyncio.run(run_peer(peer))
    except KeyboardInterrupt:
        print("Peer stopped.")
    except (OSError, ValueError) as error:
        raise SystemExit(f"Error: {error}")


if __name__ == "__main__":
    main()
