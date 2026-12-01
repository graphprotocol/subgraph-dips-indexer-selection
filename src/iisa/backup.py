"""Copies of the service's cache files in a Cloud Storage bucket.

The scores and freshness files live on 1 disk. Lost scores come back with the next daily push,
but selections are refused until then, and the freshness history exists nowhere else. With
IISA_BACKUP_URL set, such as ``gs://iisa-backups/testnet-v2``, the service copies each file to
the bucket when it changes, the scores only while they are ones it could use, and at startup
restores a file that is missing or unreadable from its copy, so neither waits on the next push nor
starts again from nothing.
"""

import contextlib
import hashlib
import http.client
import json
import logging
import os
import re
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Optional, Protocol, Self
from urllib.parse import quote

logger = logging.getLogger(__name__)

COPY_INTERVAL_SECONDS = 3600
# How long startup keeps trying a bucket it can't reach before it starts without the copy.
RESTORE_WAIT_SECONDS = 60.0
REQUEST_TIMEOUT_SECONDS = 30.0
# How long each of the bucket host's addresses has to take a connection. Short, because they are
# tried in turn, and startup has to get through them all well before Kubernetes gives up on it.
CONNECT_TIMEOUT_SECONDS = 5.0
MAX_PAUSE_SECONDS = 10.0
TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"
)
STORAGE_URL = "https://storage.googleapis.com"
# What each file's copy is called, fixed so that 2 files can't share one whatever their paths.
SCORES_COPY = "indexer_scores.json"
FRESHNESS_COPY = "freshness.json"
# Answers that may succeed if asked again; a 401 is among them, as a new token is fetched.
RETRYABLE_STATUSES = frozenset({401, 408, 429, 500, 502, 503, 504})
_BUCKET_NAME = re.compile(r"[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]")


class BackupError(Exception):
    """A request to the bucket, or for a token to use on it, failed."""

    def __init__(self, message: str, retryable: bool) -> None:
        super().__init__(message)
        self.retryable = retryable


@dataclass(frozen=True)
class BackupLocation:
    """The bucket the copies go to, and the path in it, empty or ending in "/", they go under."""

    bucket: str
    prefix: str

    @classmethod
    def parse(cls, url: str) -> Self:
        """Read ``gs://<bucket>`` or ``gs://<bucket>/<path>``, raising ValueError otherwise."""
        rest = url.removeprefix("gs://")
        bucket, _, path = rest.partition("/")
        if rest == url or not _BUCKET_NAME.fullmatch(bucket):
            raise ValueError("expected gs://<bucket> or gs://<bucket>/<path>")
        path = path.strip("/")
        return cls(bucket, f"{path}/" if path else "")

    def object_name(self, name: str) -> str:
        """The full name of the copy called ``name``, under the prefix."""
        return f"{self.prefix}{name}"

    def __str__(self) -> str:
        return f"gs://{self.bucket}/{self.prefix}"


# How a file's copy in the bucket stands. pending: not copied or restored yet. current: the copy
# holds what the file last held when looked at. failing: the last copy failed, or the service
# could not load the file. held: not copied until a restart, to keep a copy it could not restore.
CopyState = Literal["pending", "current", "failing", "held"]


@dataclass(frozen=True)
class CopyStatus:
    """How a file's copy stands, when this process last copied it, and when it last looked."""

    state: CopyState = "pending"
    copied_at: Optional[datetime] = None
    checked_at: Optional[datetime] = None


class Bucket(Protocol):
    def put(self, name: str, data: bytes) -> None: ...

    def get(self, name: str) -> Optional[bytes]: ...


class _QuickConnection(http.client.HTTPSConnection):
    """A connection that has CONNECT_TIMEOUT_SECONDS to open at each address, and then the
    request's own timeout."""

    def connect(self) -> None:
        timeout, self.timeout = self.timeout, CONNECT_TIMEOUT_SECONDS
        try:
            super().connect()
        finally:
            self.timeout = timeout
        self.sock.settimeout(timeout)


class _QuickConnectHandler(urllib.request.HTTPSHandler):
    def https_open(self, req: urllib.request.Request) -> http.client.HTTPResponse:
        return self.do_open(_QuickConnection, req)


_open_url = urllib.request.build_opener(_QuickConnectHandler).open


class GcsBucket:
    """The objects in 1 bucket, through Cloud Storage's JSON API, signed in as the pod's Google
    service account with a token from the GKE metadata server.
    """

    def __init__(self, bucket: str, open_url: Callable[..., Any] = _open_url) -> None:
        self._bucket = quote(bucket, safe="")
        self._open = open_url
        self._token: Optional[tuple[str, float]] = None
        self._token_lock = threading.Lock()

    def put(self, name: str, data: bytes) -> None:
        """Write ``data`` as the object ``name``, replacing any object of that name."""
        url = f"{STORAGE_URL}/upload/storage/v1/b/{self._bucket}/o"
        url += f"?uploadType=media&name={quote(name, safe='')}"
        headers = {"Content-Type": "application/octet-stream"}
        request = urllib.request.Request(url, data=data, headers=headers, method="POST")
        if self._send(request) is None:
            raise BackupError(f"No bucket at {url}", retryable=False)

    def get(self, name: str) -> Optional[bytes]:
        """The object ``name``'s content, or None when there is no such object."""
        url = f"{STORAGE_URL}/storage/v1/b/{self._bucket}/o/{quote(name, safe='')}?alt=media"
        return self._send(urllib.request.Request(url, method="GET"))

    def _send(self, request: urllib.request.Request) -> Optional[bytes]:
        """Send ``request`` with a token and return the answer's body, or None for a 404."""
        request.add_header("Authorization", f"Bearer {self._access_token()}")
        what = f"{request.get_method()} {request.full_url}"
        try:
            with self._open(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
                return bytes(response.read())
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code == 401:
                self._forget_token()
            raise BackupError(f"{what} returned {e.code}", e.code in RETRYABLE_STATUSES) from e
        except (OSError, http.client.HTTPException) as e:
            raise BackupError(f"{what} failed: {e!r}", retryable=True) from e

    def _access_token(self) -> str:
        """A token for the pod's Google service account, fetched again a minute before it ends."""
        with self._token_lock:
            if self._token is not None and time.monotonic() < self._token[1]:
                return self._token[0]
            request = urllib.request.Request(TOKEN_URL, headers={"Metadata-Flavor": "Google"})
            try:
                with self._open(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
                    body = json.loads(response.read())
                token, lifetime = str(body["access_token"]), float(body["expires_in"])
            except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError) as e:
                raise BackupError(f"No token from the GKE metadata server: {e!r}", True) from e
            self._token = (token, time.monotonic() + lifetime - 60)
            return token

    def _forget_token(self) -> None:
        with self._token_lock:
            self._token = None


class Backup:
    """Copies the cache files to a bucket and restores them from it."""

    def __init__(
        self,
        location: BackupLocation,
        bucket: Bucket,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        restore_wait: float = RESTORE_WAIT_SECONDS,
    ) -> None:
        self.location = location
        self._bucket = bucket
        self._sleep = sleep
        self._clock = clock
        self._restore_wait = restore_wait
        # The digest of what each file held when last copied or restored, so an unchanged file
        # isn't copied again.
        self._copied: dict[str, str] = {}
        # Files not restored at startup from a copy that may exist. Copying them would replace that
        # copy, maybe the only full history, with what the service started again from.
        self._held: set[str] = set()
        self._lock = threading.Lock()
        self._statuses: dict[str, CopyStatus] = {}

    def status(self, path: str) -> CopyStatus:
        """How the copy of the file at ``path`` stands. Takes no lock, since a copy keeps it for as
        long as the bucket takes to answer and a health check can't wait that long.
        """
        return self._statuses.get(path, CopyStatus())

    def _mark(self, path: str, state: CopyState, copied: bool = False) -> None:
        now = datetime.now(timezone.utc)
        self._statuses[path] = CopyStatus(
            state, now if copied else self.status(path).copied_at, now
        )

    def _mark_missing(self, path: str) -> None:
        if path in self._copied:
            logger.error("%s is gone, so it is no longer copied to %s", path, self.location)
            self._mark(path, "failing")
            return
        logger.debug("No %s to copy to the bucket yet", path)
        self._mark(path, self.status(path).state)

    def restore(self, path: str, copy: str, hold: bool = False) -> bool:
        """Write the bucket's copy called ``copy`` over the file at ``path``. True when it did;
        False when there is no copy, the bucket stayed unreachable for the restore wait, or the
        file couldn't be written. With ``hold``, a file whose copy couldn't be read or written here
        isn't copied until restart, as it builds on itself.
        """
        name = self.location.object_name(copy)
        try:
            data = self._get_retrying(name)
        except BackupError as e:
            self._mark(path, "failing")
            logger.error(
                "Could not restore %s from gs://%s/%s (%s); starting without it",
                path,
                self.location.bucket,
                name,
                e,
            )
            if hold:
                self.hold(path)
            return False
        if data is None:
            logger.warning("No copy of %s in %s to restore it from", path, self.location)
            return False
        try:
            _write_atomically(path, data)
        except OSError as e:
            self._mark(path, "failing")
            logger.error("Could not write the restored %s: %s", path, e)
            if hold:
                self.hold(path)
            return False
        with self._lock:
            self._copied[path] = _digest(data)
            self._mark(path, "current")
        logger.info(
            "Restored %s from gs://%s/%s (%d bytes)", path, self.location.bucket, name, len(data)
        )
        return True

    def reject_restored(self, path: str) -> None:
        """Note that the service could not load the file it restored at ``path``, if it did, so it
        is looked at again before it counts as copied."""
        with self._lock:
            if self._copied.pop(path, None) is not None:
                self._mark(path, "failing")

    def hold(self, path: str) -> None:
        """Stop copying the file at ``path`` until the service restarts, so the copy in the
        bucket, which it couldn't restore or use, isn't replaced by what it started again from."""
        with self._lock:
            self._held.add(path)
            self._mark(path, "held")
        logger.error(
            "Not copying %s to %s until the service restarts, so the copy there is kept; the "
            "bucket's older versions keep it after that",
            path,
            self.location,
        )

    def copy_if_changed(
        self, path: str, copy: str, check: Optional[Callable[[bytes], object]] = None
    ) -> None:
        """Copy the file at ``path`` to the bucket as ``copy`` unless it holds what was last
        copied or restored, or ``check`` raises on what it holds, so a file the service can't use
        never replaces a copy it can. A failure is logged and the next call tries again.
        """
        with self._lock:
            if path in self._held:
                self._mark(path, "held")
                logger.warning(
                    "Not copying %s: it could not be restored from its copy at startup", path
                )
                return
            try:
                data = Path(path).read_bytes()
            except FileNotFoundError:
                self._mark_missing(path)
                return
            except OSError as e:
                logger.error("Could not read %s to copy it to the bucket: %s", path, e)
                self._mark(path, "failing")
                return
            digest = _digest(data)
            if self._copied.get(path) == digest:
                logger.debug("%s is unchanged since its last copy", path)
                self._mark(path, "current")
                return
            if check is not None and not _passes(check, path, data):
                self._mark(path, "failing")
                return
            name = self.location.object_name(copy)
            try:
                self._bucket.put(name, data)
            except BackupError as e:
                logger.error(
                    "Could not copy %s to gs://%s/%s: %s", path, self.location.bucket, name, e
                )
                self._mark(path, "failing")
                return
            except Exception:
                self._mark(path, "failing")
                raise
            self._copied[path] = digest
            self._mark(path, "current", copied=True)
        logger.info(
            "Copied %s to gs://%s/%s (%d bytes)", path, self.location.bucket, name, len(data)
        )

    def _get_retrying(self, name: str) -> Optional[bytes]:
        """The object ``name``, asked for again with growing pauses while a failure may clear up
        and the restore wait lasts.
        """
        deadline = self._clock() + self._restore_wait
        pause = 1.0
        while True:
            try:
                return self._bucket.get(name)
            except BackupError as e:
                left = deadline - self._clock()
                if not e.retryable or left <= 0:
                    raise
                wait = min(pause, left)
                logger.warning(
                    "Reading %s from the bucket failed (%s); retrying in %.0fs", name, e, wait
                )
                self._sleep(wait)
                pause = min(pause * 2, MAX_PAUSE_SECONDS)


def backup_from(url: Optional[str]) -> Optional[Backup]:
    """A Backup to the bucket ``url`` names, or None when it is unset."""
    if not url:
        return None
    location = BackupLocation.parse(url)
    return Backup(location, GcsBucket(location.bucket))


def _passes(check: Callable[[bytes], object], path: str, data: bytes) -> bool:
    """Whether ``check`` accepts ``data``, the file at ``path``, logging why when it doesn't."""
    try:
        check(data)
    except Exception as e:
        logger.error(
            "Not copying %s, which holds nothing the service can use: %s", path, e, exc_info=True
        )
        return False
    return True


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _write_atomically(path: str, data: bytes) -> None:
    """Write ``data`` over ``path`` through a temp file beside it, named as the service's other
    writes name theirs so that startup removes one a crash left behind, then flush the folder so
    the rename survives a power cut.
    """
    parent = os.path.dirname(path) or "."
    os.makedirs(parent, exist_ok=True)
    tmp_path = f"{path}.{uuid.uuid4().hex}.tmp"
    try:
        with open(tmp_path, "xb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.remove(tmp_path)
        raise
    try:
        folder = os.open(parent, os.O_RDONLY)
        try:
            os.fsync(folder)
        finally:
            os.close(folder)
    except OSError as e:
        # The file is already in place, so this only costs its survival through a power cut.
        logger.warning("Could not flush %s to disk after restoring %s: %s", parent, path, e)
