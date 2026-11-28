"""Reference-counted on-disk buckets.

A shared exchange materialises its result once, but several terminals may read
it.  When the memory budget forces that result to disk, the buckets belong to
the *exchange*, not to any single terminal.  This store therefore keeps an
explicit set of owners per bucket:

* :meth:`BucketStore.create` registers the creator as the first owner,
* :meth:`BucketStore.open` adds an owner and returns a streaming handle,
* :meth:`BucketStore.release` drops one owner and unlinks the file **only**
  when the last owner is gone.

That last rule is what stops one terminal finishing early from deleting a
bucket another terminal is still reading.  Temporary per-terminal reshuffle
buckets are owned by that terminal alone, so they *are* removed when it
finishes — without touching the shared exchange buckets.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any, Sequence

from .errors import QueryError

Row = tuple[Any, ...]


def _serialise_row(row: Sequence[Any]) -> str:
    return json.dumps(list(row), ensure_ascii=False, separators=(",", ":"))


class SpillReadHandle:
    """Streaming iterator over one spilled bucket; releases it on close."""

    __slots__ = ("store", "name", "owner", "_fh", "_closed")

    def __init__(self, store: "BucketStore", name: str, owner: str) -> None:
        self.store = store
        self.name = name
        self.owner = owner
        self._fh = None
        self._closed = False

    def __iter__(self) -> "SpillReadHandle":
        return self

    def __next__(self) -> Row:
        if self._closed:
            raise StopIteration
        if self._fh is None:
            self._fh = self.store._path(self.name).open("r", encoding="utf-8")
        line = self._fh.readline()
        if not line:
            self.close()
            raise StopIteration
        return tuple(json.loads(line))

    def read_all(self) -> list[Row]:
        return list(self)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            if self._fh is not None:
                self._fh.close()
                self._fh = None
            self.store.release(self.name, self.owner)

    def __enter__(self) -> "SpillReadHandle":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()


class BucketStore:
    """A directory of JSONL bucket files with per-bucket owner sets."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._paths: dict[str, Path] = {}
        self._owners: dict[str, set[str]] = {}
        self._sizes: dict[str, int] = {}
        self._created = 0
        self._spill_bytes_written = 0
        self._files_unlinked = 0
        self._closed = False

    # -- lifecycle ---------------------------------------------------------
    def create(self, name: str, rows: Any, owner: str) -> Path:
        if self._closed:
            raise QueryError("cannot create a bucket in a closed store")
        if name in self._paths:
            raise QueryError(f"bucket {name!r} already exists")
        path = self.root / f"{name}.jsonl"
        size = 0
        with path.open("w", encoding="utf-8") as fh:
            for row in rows:
                line = _serialise_row(row)
                fh.write(line)
                fh.write("\n")
                size += len(line.encode("utf-8")) + 1
        self._paths[name] = path
        self._owners[name] = {owner}
        self._sizes[name] = size
        self._created += 1
        self._spill_bytes_written += size
        return path

    def acquire(self, name: str, owner: str) -> Path:
        if name not in self._paths:
            raise QueryError(f"bucket {name!r} does not exist (already released?)")
        self._owners[name].add(owner)
        return self._paths[name]

    def release(self, name: str, owner: str) -> bool:
        """Drop ``owner``'s reference; returns True if the file was unlinked."""
        if name not in self._paths:
            raise QueryError(f"bucket {name!r} does not exist")
        owners = self._owners[name]
        if owner not in owners:
            raise QueryError(
                f"owner {owner!r} does not hold a reference on bucket {name!r}"
            )
        owners.discard(owner)
        if owners:
            return False
        path = self._paths.pop(name)
        del self._owners[name]
        del self._sizes[name]
        if path.exists():
            path.unlink()
            self._files_unlinked += 1
        if self._closed and not self._paths:
            shutil.rmtree(self.root, ignore_errors=True)
        return True

    # -- reading -----------------------------------------------------------
    def _path(self, name: str) -> Path:
        path = self._paths.get(name)
        if path is None:
            raise QueryError(f"cannot read missing bucket {name!r}")
        return path

    def open(self, name: str, owner: str) -> SpillReadHandle:
        self.acquire(name, owner)
        return SpillReadHandle(self, name, owner)

    def read_all(self, name: str, owner: str) -> list[Row]:
        with self.open(name, owner) as handle:
            return handle.read_all()

    # -- introspection -----------------------------------------------------
    def exists(self, name: str) -> bool:
        return name in self._paths

    def owners(self, name: str) -> set[str]:
        return set(self._owners.get(name, ()))

    def refcount(self, name: str) -> int:
        return len(self._owners.get(name, ()))

    def size_of(self, name: str) -> int:
        return self._sizes.get(name, 0)

    def names(self) -> list[str]:
        return sorted(self._paths)

    def live_files(self) -> list[str]:
        return sorted(str(p) for p in self._paths.values())

    @property
    def spill_bytes_written(self) -> int:
        return self._spill_bytes_written

    @property
    def files_unlinked(self) -> int:
        return self._files_unlinked

    def close(self) -> None:
        """Release the store's directory.

        Buckets still referenced by an open reader are left on disk: their
        paths stay registered (and the reader can finish), but the store stops
        tracking newly created buckets.  When the last reader of a leaked
        bucket closes it, :meth:`release` unlinks that file and then tries to
        remove the directory again.  A store with no live buckets removes the
        whole directory at once.
        """
        still_live = {
            name: path for name, path in self._paths.items() if self._owners[name]
        }
        if not still_live:
            self._paths.clear()
            self._owners.clear()
            self._sizes.clear()
            shutil.rmtree(self.root, ignore_errors=True)
            self._closed = True
            return
        # Keep live entries so open readers can still finish, but mark closed
        # so no new buckets are created by this store.
        self._paths = still_live
        self._owners = {n: self._owners[n] for n in still_live}
        self._sizes = {n: self._sizes[n] for n in still_live}
        self._closed = True

    def __enter__(self) -> "BucketStore":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()
