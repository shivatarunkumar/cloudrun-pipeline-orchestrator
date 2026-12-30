"""Live run state as small JSON files in GCS. Conditional writes provide the locking."""

import json
from collections.abc import Callable

from google.api_core import exceptions as gexc


class Conflict(Exception):
    """Someone else changed the file since we read it."""


class GcsStateStore:
    def __init__(self, bucket):
        self._bucket = bucket

    def read(self, path: str) -> tuple[dict | None, int]:
        """Return (data, generation), or (None, 0) if the file does not exist."""
        blob = self._bucket.get_blob(path)
        if blob is None:
            return None, 0
        try:
            text = blob.download_as_bytes(if_generation_match=blob.generation)
        except (gexc.NotFound, gexc.PreconditionFailed) as exc:
            raise Conflict(path) from exc
        return json.loads(text), blob.generation

    def write(self, path: str, data: dict, generation: int) -> None:
        """Write only if the file is still at `generation` (0 = must not exist)."""
        try:
            self._bucket.blob(path).upload_from_string(
                json.dumps(data), content_type="application/json",
                if_generation_match=generation)
        except gexc.PreconditionFailed as exc:
            raise Conflict(path) from exc

    def put(self, path: str, data: dict) -> None:
        self._bucket.blob(path).upload_from_string(
            json.dumps(data), content_type="application/json")

    def delete(self, path: str) -> None:
        try:
            self._bucket.blob(path).delete()
        except gexc.NotFound:
            pass

    def list(self, prefix: str) -> list[str]:
        return [b.name for b in self._bucket.client.list_blobs(self._bucket, prefix=prefix)]


def update(store, path: str, change: Callable[[dict | None], dict | None]) -> dict | None:
    """Read, change and conditionally write, retrying on conflict.

    `change` returns the new data, or None to leave the file alone. Returns the current data.
    """
    for _ in range(5):
        try:
            data, generation = store.read(path)
            new = change(dict(data) if data is not None else None)
            if new is None:
                return data
            store.write(path, new, generation)
            return new
        except Conflict:
            continue
    raise Conflict(f"{path}: still contended after 5 tries")
