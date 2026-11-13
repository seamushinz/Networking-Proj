# local peer launch and final file comparison
import hashlib
import shutil
import subprocess
import sys
import time
from pathlib import Path
from config import load

def file_hash(path):
    result = hashlib.sha256()
    with path.open('rb') as stream:
        # hash in blocks to limit memory use
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            result.update(block)
    return result.hexdigest()

def demo():
    source = Path(__file__).resolve().parent
    root = source / 'demo_run'
    # fresh demo data each run; no linked folder
    if root.is_symlink():
        raise ValueError('demo_run must be a regular directory')
    if root.exists():
        shutil.rmtree(root)
    root.mkdir()
    config, peers = load(source)
    (root / 'Common.cfg').write_bytes((source / 'Common.cfg').read_bytes())
    # local addresses only in demo_run
    rows = []
    for number, info in enumerate(peers):
        rows.append(f'{info.id} 127.0.0.1 {6101 + number} {int(info.seed)}')
    (root / 'PeerInfo.cfg').write_text('\n'.join(rows) + '\n')
    # supplied file from the first configured seed
    for info in peers:
        if info.seed:
            seed_file = source / f'peer_{info.id}' / config.filename
            break
    for info in peers:
        directory = root / f'peer_{info.id}'
        directory.mkdir()
        # starting data only for configured seeds
        if info.seed:
            shutil.copyfile(seed_file, directory / config.filename)
    expected = file_hash(seed_file)
    processes = []
    consoles = []
    try:
        for info in peers:
            # separate console file for each peer
            output = (root / f'console_peer_{info.id}.txt').open('w')
            consoles.append(output)
            command = [sys.executable, str(source / 'peerProcess.py'), str(info.id), '--data-root', str(root)]
            processes.append(subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT))
            time.sleep(0.25)
        # three-minute limit for a stuck demo
        deadline = time.monotonic() + 180
        # progress immediately, then every ten seconds
        status_at = time.monotonic()
        while any(process.poll() is None for process in processes):
            if any(process.poll() not in (None, 0) for process in processes):
                raise RuntimeError('A peer failed; see console_peer_*.txt')
            if time.monotonic() > deadline:
                raise TimeoutError('Demo timed out; see console files and peer logs')
            if time.monotonic() >= status_at:
                print('Download in progress...', flush=True)
                status_at = time.monotonic() + 10
            time.sleep(0.1)
        if any(process.returncode != 0 for process in processes):
            raise RuntimeError('A peer failed; see console_peer_*.txt')
        # each finished hash against the original
        for info in peers:
            actual = file_hash(root / f'peer_{info.id}' / config.filename)
            if actual != expected:
                raise RuntimeError(f'File mismatch for peer {info.id}')
            print(f'Peer {info.id}: file hash matches')
        print('PASS: all peers finished, exited, and have identical files.')
    # remaining children stopped on success or failure
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        # five seconds to exit before a forced stop
        for process in processes:
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for output in consoles:
            output.close()

if __name__ == '__main__':
    if len(sys.argv) != 1:
        sys.exit('Usage: python demo.py')
    try:
        demo()
    except (OSError, ValueError, RuntimeError, TimeoutError) as error:
        sys.exit(f'Error: {error}')