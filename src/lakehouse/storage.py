"""Tiny storage abstraction for the landing zone: a local folder or a Unity Catalog Volume."""

from __future__ import annotations

import io
import logging
import os
from pathlib import Path
from typing import Protocol

log = logging.getLogger(__name__)


class Store(Protocol):
    root: str

    def read_bytes(self, rel: str) -> bytes: ...
    def write_bytes(self, rel: str, data: bytes) -> str: ...
    def exists(self, rel: str) -> bool: ...
    def list_files(self, rel: str) -> list[str]: ...


class LocalStore:
    def __init__(self, root: str | Path):
        self.root = str(root)
        Path(self.root).mkdir(parents=True, exist_ok=True)

    def _p(self, rel: str) -> Path:
        return Path(self.root) / rel

    def read_bytes(self, rel: str) -> bytes:
        return self._p(rel).read_bytes()

    def write_bytes(self, rel: str, data: bytes) -> str:
        p = self._p(rel)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        return str(p)

    def exists(self, rel: str) -> bool:
        return self._p(rel).exists()

    def list_files(self, rel: str) -> list[str]:
        base = self._p(rel)
        if not base.is_dir():
            return []
        return sorted(str(p.relative_to(self.root)) for p in base.iterdir() if p.is_file())


class VolumeStore:
    """Unity Catalog Volume access through the Databricks SDK Files API.

    Used from GitHub Actions, where the Volume is not mounted as a file system.
    """

    def __init__(self, root: str, client=None):
        if client is None:
            from databricks.sdk import WorkspaceClient  # imported lazily, optional dependency

            client = WorkspaceClient()
        self.root = root.rstrip("/")
        self.client = client

    def _p(self, rel: str) -> str:
        return f"{self.root}/{rel}"

    def read_bytes(self, rel: str) -> bytes:
        resp = self.client.files.download(self._p(rel))
        return resp.contents.read()

    def write_bytes(self, rel: str, data: bytes) -> str:
        path = self._p(rel)
        self.client.files.upload(path, io.BytesIO(data), overwrite=True)
        return path

    def exists(self, rel: str) -> bool:
        try:
            self.client.files.get_metadata(self._p(rel))
            return True
        except Exception:  # noqa: BLE001 - SDK raises NotFound subclasses
            return False

    def list_files(self, rel: str) -> list[str]:
        try:
            entries = list(self.client.files.list_directory_contents(self._p(rel)))
        except Exception as exc:  # noqa: BLE001
            log.info("Directory %s not listable (%s)", self._p(rel), type(exc).__name__)
            return []
        prefix = f"{self.root}/"
        return sorted(
            e.path[len(prefix) :] for e in entries if not getattr(e, "is_directory", False)
        )


def local_exists(path: str) -> bool:
    return os.path.isdir(path)
