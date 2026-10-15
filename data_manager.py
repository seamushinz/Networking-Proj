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
		"""Write one chunk atomically enough for local peer use."""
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
	def prepare(self, config, seed):
		self.config = config
		self.final = self.peer_dir / config.filename
		self.have = set()
		if seed:
			if not self.final.is_file() or self.final.stat().st_size != config.size:
				raise ValueError('seed file missing or size wrong')
			# splig seed into same chunk files used by downloads
			with self.final.open(mode='rb') as source:
				for index in range(config.count):
					data = source.read(config.length(index))
					self.save_chunk(config.filename, index, data)
					self.have.add(index)
	@property
	def complete(self):
 		return len(self.have) == self.config.count

	def put(self, file_id, index, data):
		if len(data) != self.config.length(index):
			raise ValueError('Wrong piece length')
		
		if index in self.have:
			return False
		
		self.save_chunk(file_id, index, data)
		self.have.add(index)

		if self.complete:
			self.assemble()
			
		return True

	def assemble(self):
		# sorted chunk numbers
		with self.final.open('wb') as output:
			for index in self.list_chunks(self.config.filename):
				if index in self.have:
					output.write(self.read_chunk(self.config.filename, index))
