# saves and manages file chunks locally for peer
# each peer gets its own folder where its chunks are stored

from __future__ import annotations

from pathlib import Path


class DataManager:
	"""Store and retrieve chunks belonging to one peer."""

	def __init__(self, root: Path | str, peer_id: str) -> None:
		self.peer_dir = Path(root) / f"peer_{peer_id}"
		self.peer_dir.mkdir(parents=True, exist_ok=True)
		self.have = set()

	def _chunk_path(self, file_id: str, chunk_id: int) -> Path:
		if not file_id or Path(file_id).name != file_id:
			raise ValueError("file_id must be a simple file name")
		if chunk_id < 0:
			raise ValueError("chunk_id must be non-negative")
		return self.peer_dir / f"{file_id}.chunk_{chunk_id}"

	def save_chunk(self, file_id: str, chunk_id: int, data: bytes) -> Path:
		# write one chunk
		if not isinstance(data, bytes):
			raise TypeError("data must be bytes")
		path = self._chunk_path(file_id, chunk_id)
		path.write_bytes(data)
		return path

	def read_chunk(self, file_id: str, chunk_id: int) -> bytes:
		return self._chunk_path(file_id, chunk_id).read_bytes()

	def has_chunk(self, file_id: str, chunk_id: int) -> bool:
		return self._chunk_path(file_id, chunk_id).is_file()

	def list_chunks(self, file_id: str) -> list[int]:
		prefix = f"{file_id}.chunk_"
		chunks = []
		for path in self.peer_dir.glob(f"{file_id}.chunk_*"):
			suffix = path.name[len(prefix):]
			if path.is_file() and suffix.isdigit():
				chunks.append(int(suffix))
		return sorted(chunks)

	# prepares which file this peer is sharing and what pieces it has
	def prepare(self, config, seed):
		self.config = config
		self.final = self.peer_dir / config.filename
		self.have = set()
		if seed:
			if not self.final.is_file() or self.final.stat().st_size != config.size:
				raise ValueError('seed file missing or size wrong')
			# split seed into same chunk files used by downloads
			with self.final.open(mode='rb') as source:
				for index in range(config.count):
					data = source.read(config.length(index))
					self.save_chunk(config.filename, index, data)
					self.have.add(index)

	@property
	def complete(self):
 		return len(self.have) == self.config.count

	def put(self, file_id, index, data):
		# check for valid data
		if file_id != self.config.filename:
			raise ValueError('wrong file name')

		if not isinstance(index, int):
			raise TypeError('piece index must be int')

		if index < 0:
			raise ValueError('piece index must be positive')

		if index >= self.config.count:
			raise ValueError('piece index too large')

		if not isinstance(data, bytes):
			raise TypeError('piece data must be bytes')

		# compare received piece size with the expected for this file
		expected_size = self.config.length(index)
		actual_size = len(data)

		if actual_size != expected_size:
			raise ValueError('wrong piece length')

		# already have this piece downloaded
		if index in self.have:
			return False

		# actually save the piece
		self.save_chunk(file_id, index, data)
		self.have.add(index)

		# combine downloaded pieces into the final output file
		if self.complete:
			self.assemble()

		return True

	# check and combine pieces into the output file
	def assemble(self):
		if not self.complete:
			raise ValueError('Still missing pieces')

		filename = self.config.filename
		piece_count = self.config.count
		total_size = 0

		# check pieces before opening output file
		for index in range(piece_count):
			if index not in self.have:
				raise ValueError(f'missing piece {index}')

			if not self.has_chunk(filename, index):
				raise ValueError(f'piece {index} missing from files')

			path = self._chunk_path(filename, index)
			actual_size = path.stat().st_size
			expected_size = self.config.length(index)

			if actual_size != expected_size:
				raise ValueError(f'wrong size for piece {index}')

			total_size = total_size + actual_size

		if total_size != self.config.size:
			raise ValueError('total size does not match expected from config')

		# write in piece order even if arrived out of order
		with self.final.open('wb') as output:
			for index in range(piece_count):
				data = self.read_chunk(filename, index)
				output.write(data)
