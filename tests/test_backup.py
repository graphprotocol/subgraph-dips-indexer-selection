"""Copying the cache files to a bucket and restoring them from it."""

import http.client
import json
import logging
import os
import socket
import ssl
import stat
import threading
import time
import urllib.error
from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Any, Optional

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from iisa import backup, score_loader
from iisa import iisa_http_endpoints as endpoints
from iisa.backup import Backup, BackupError, BackupLocation, GcsBucket
from iisa.freshness import Check, FreshnessStore, minute_index, minute_text
from iisa.iisa_http_endpoints import IISAState, Settings, app

CHAIN = "arbitrum-one"
INDEXER = "0x" + "a1" * 20
MINUTE = minute_index(datetime(2026, 11, 20, 9, tzinfo=timezone.utc))
TOKEN_ANSWER = json.dumps({"access_token": "tok", "expires_in": 3600}).encode()
REFUSED = BackupError("GET returned 403", retryable=False)
UNAVAILABLE = BackupError("GET returned 503", retryable=True)


class FakeBucket:
    """A bucket in memory that raises the queued failures, 1 per call, before it answers."""

    def __init__(self, objects: Optional[dict[str, bytes]] = None) -> None:
        self.objects = dict(objects or {})
        self.failures: list[Exception] = []
        self.gets: list[str] = []
        self.puts: list[str] = []

    def get(self, name: str) -> Optional[bytes]:
        self.gets.append(name)
        if self.failures:
            raise self.failures.pop(0)
        return self.objects.get(name)

    def put(self, name: str, data: bytes) -> None:
        self.puts.append(name)
        if self.failures:
            raise self.failures.pop(0)
        self.objects[name] = data


class Clock:
    """A monotonic clock that only moves when slept on."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class Answer:
    def __init__(self, body: bytes) -> None:
        self._body = body

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> "Answer":
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


class Opener:
    """Stands in for urlopen: records each request and gives the next queued answer."""

    def __init__(self, *answers: Any) -> None:
        self.answers = list(answers)
        self.requests: list[Any] = []

    def __call__(self, request: Any, timeout: float) -> Answer:
        self.requests.append(request)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return Answer(answer)


def _http_error(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError("https://storage.googleapis.com", code, "no", None, None)  # type: ignore[arg-type]


def _full_disk(*_args: object) -> None:
    raise OSError("No space left on device")


def _backup(bucket: FakeBucket, clock: Optional[Clock] = None) -> Backup:
    clock = clock or Clock()
    location = BackupLocation.parse("gs://iisa-test/testnet")
    return Backup(location, bucket, sleep=clock.sleep, clock=clock)


class TestLocation:
    @pytest.mark.parametrize(
        ("url", "bucket", "prefix"),
        [
            ("gs://iisa-test", "iisa-test", ""),
            ("gs://iisa-test/", "iisa-test", ""),
            ("gs://iisa-test/testnet-v2", "iisa-test", "testnet-v2/"),
            ("gs://iisa-test/a/b/", "iisa-test", "a/b/"),
        ],
    )
    def test_reads_a_bucket_and_a_path(self, url, bucket, prefix):
        location = BackupLocation.parse(url)

        assert (location.bucket, location.prefix) == (bucket, prefix)
        assert location.object_name("freshness.json") == f"{prefix}freshness.json"

    @pytest.mark.parametrize("url", ["iisa-test", "s3://iisa-test", "gs://", "gs:///x", "gs://A"])
    def test_refuses_anything_else(self, url):
        with pytest.raises(ValueError, match="gs://<bucket>"):
            BackupLocation.parse(url)

    def test_a_bad_setting_stops_startup_and_an_empty_one_is_off(self):
        with pytest.raises(ValidationError):
            Settings(backup_url="s3://iisa-test")

        assert Settings(backup_url="").backup_url is None


class TestGcsBucket:
    def test_put_sends_the_data_signed_in_as_the_pod(self):
        opener = Opener(TOKEN_ANSWER, b"{}")

        GcsBucket("iisa-test", open_url=opener).put("testnet/freshness.json", b"saved")

        token, upload = opener.requests
        assert token.get_header("Metadata-flavor") == "Google"
        assert upload.get_method() == "POST" and upload.data == b"saved"
        assert upload.full_url == (
            "https://storage.googleapis.com/upload/storage/v1/b/iisa-test/o"
            "?uploadType=media&name=testnet%2Ffreshness.json"
        )
        assert upload.get_header("Authorization") == "Bearer tok"

    def test_get_gives_the_object_and_reuses_the_token(self):
        opener = Opener(TOKEN_ANSWER, b"saved", b"again")
        bucket = GcsBucket("iisa-test", open_url=opener)

        assert bucket.get("testnet/freshness.json") == b"saved"
        assert bucket.get("testnet/freshness.json") == b"again"
        assert len(opener.requests) == 3
        assert opener.requests[1].full_url == (
            "https://storage.googleapis.com/storage/v1/b/iisa-test/o/testnet%2Ffreshness.json"
            "?alt=media"
        )

    def test_a_missing_object_is_none_but_a_missing_bucket_fails(self):
        opener = Opener(TOKEN_ANSWER, _http_error(404), _http_error(404))
        bucket = GcsBucket("iisa-test", open_url=opener)

        assert bucket.get("testnet/freshness.json") is None
        with pytest.raises(BackupError) as raised:
            bucket.put("testnet/freshness.json", b"saved")
        assert not raised.value.retryable

    @pytest.mark.parametrize(
        ("failure", "retryable"),
        [
            (_http_error(403), False),
            (_http_error(503), True),
            (_http_error(429), True),
            (urllib.error.URLError("no route"), True),
            (TimeoutError("timed out"), True),
            (http.client.IncompleteRead(b"par"), True),
            (http.client.BadStatusLine("garbled"), True),
        ],
    )
    def test_says_whether_a_failure_may_clear_up(self, failure, retryable):
        bucket = GcsBucket("iisa-test", open_url=Opener(TOKEN_ANSWER, failure))

        with pytest.raises(BackupError) as raised:
            bucket.get("testnet/freshness.json")

        assert raised.value.retryable is retryable

    def test_a_rejected_token_is_fetched_again(self):
        opener = Opener(TOKEN_ANSWER, _http_error(401), TOKEN_ANSWER, b"saved")
        bucket = GcsBucket("iisa-test", open_url=opener)

        with pytest.raises(BackupError) as raised:
            bucket.get("testnet/freshness.json")

        assert raised.value.retryable
        assert bucket.get("testnet/freshness.json") == b"saved"
        assert len(opener.requests) == 4

    @pytest.mark.parametrize(
        "failure", [urllib.error.URLError("no host"), http.client.IncompleteRead(b"{")]
    )
    def test_no_token_is_a_failure_that_may_clear_up(self, failure):
        bucket = GcsBucket("iisa-test", open_url=Opener(failure))

        with pytest.raises(BackupError, match="metadata server") as raised:
            bucket.get("testnet/freshness.json")

        assert raised.value.retryable


class TestConnecting:
    @staticmethod
    def _resolve_to(monkeypatch: pytest.MonkeyPatch, *addresses: tuple[str, int]) -> None:
        found = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", address) for address in addresses]
        monkeypatch.setattr(socket, "getaddrinfo", lambda *_args, **_kwargs: found)

    def test_each_address_gets_a_short_time_to_connect(self, monkeypatch):
        self._resolve_to(monkeypatch, *((f"192.0.2.{i}", 443) for i in range(9)))
        timeouts: list[Optional[float]] = []

        def drop(sock: socket.socket, _address: Any) -> None:
            timeouts.append(sock.gettimeout())
            raise TimeoutError("timed out")

        monkeypatch.setattr(socket.socket, "connect", drop)
        bucket = GcsBucket("iisa-test")
        bucket._token = ("tok", time.monotonic() + 3600)

        with pytest.raises(BackupError) as caught:
            bucket.get("testnet/freshness.json")

        assert timeouts == [backup.CONNECT_TIMEOUT_SECONDS] * 9
        assert caught.value.retryable

    def test_a_slow_answer_has_the_whole_request_timeout(self, monkeypatch):
        """An answer slower than the time to connect still arrives, past 2 dead addresses."""
        monkeypatch.setattr(backup, "CONNECT_TIMEOUT_SECONDS", 0.1)
        real_connect = socket.socket.connect
        server = socket.create_server(("127.0.0.1", 0))
        port = server.getsockname()[1]

        def connect(sock: socket.socket, address: Any) -> None:
            if address[0].startswith("192.0.2."):
                time.sleep(sock.gettimeout() or 0)
                raise TimeoutError("timed out")
            real_connect(sock, address)

        def answer() -> None:
            taken, _ = server.accept()
            with taken:
                taken.recv(65536)
                time.sleep(0.5)
                taken.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nsaved")

        self._resolve_to(monkeypatch, ("192.0.2.1", port), ("192.0.2.2", port), ("127.0.0.1", port))
        monkeypatch.setattr(socket.socket, "connect", connect)
        monkeypatch.setattr(ssl.SSLContext, "wrap_socket", lambda _context, sock, **_kwargs: sock)
        bucket = GcsBucket("iisa-test")
        bucket._token = ("tok", time.monotonic() + 3600)
        answering = threading.Thread(target=answer, daemon=True)
        answering.start()

        with server:
            assert bucket.get("testnet/freshness.json") == b"saved"
        answering.join(5)


class TestRestore:
    def test_writes_the_copy_in_place(self, tmp_path):
        path = tmp_path / "freshness.json"
        bucket = FakeBucket({"testnet/freshness.json": b"saved"})

        assert _backup(bucket).restore(str(path), path.name)

        assert path.read_bytes() == b"saved"
        assert [p.name for p in tmp_path.iterdir()] == ["freshness.json"]

    def test_the_restored_file_and_its_folder_reach_the_disk(self, tmp_path, monkeypatch):
        synced: list[bool] = []
        real_fsync = os.fsync

        def fsync(fd: int) -> None:
            synced.append(stat.S_ISDIR(os.fstat(fd).st_mode))
            real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fsync)
        bucket = FakeBucket({"testnet/freshness.json": b"saved"})

        assert _backup(bucket).restore(str(tmp_path / "freshness.json"), "freshness.json")

        assert synced == [False, True]

    def test_without_a_copy_writes_nothing(self, tmp_path):
        path = tmp_path / "freshness.json"

        assert not _backup(FakeBucket()).restore(str(path), path.name)

        assert not path.exists()

    def test_asks_again_while_the_bucket_may_come_back(self, tmp_path):
        bucket = FakeBucket({"testnet/freshness.json": b"saved"})
        bucket.failures = [UNAVAILABLE, UNAVAILABLE, UNAVAILABLE]
        clock = Clock()

        assert _backup(bucket, clock).restore(str(tmp_path / "freshness.json"), "freshness.json")

        assert clock.sleeps == [1.0, 2.0, 4.0]

    def test_gives_up_once_the_wait_is_over(self, tmp_path, caplog):
        bucket = FakeBucket({"testnet/freshness.json": b"saved"})
        bucket.failures = [UNAVAILABLE] * 100
        clock = Clock()

        with caplog.at_level(logging.ERROR, logger="iisa.backup"):
            assert not _backup(bucket, clock).restore(
                str(tmp_path / "freshness.json"), "freshness.json"
            )

        assert sum(clock.sleeps) == backup.RESTORE_WAIT_SECONDS
        assert max(clock.sleeps) == backup.MAX_PAUSE_SECONDS
        assert "Could not restore" in caplog.records[-1].getMessage()

    def test_gives_up_at_once_on_a_refusal(self, tmp_path):
        bucket = FakeBucket({"testnet/freshness.json": b"saved"})
        bucket.failures = [REFUSED]
        clock = Clock()

        assert not _backup(bucket, clock).restore(
            str(tmp_path / "freshness.json"), "freshness.json"
        )

        assert clock.sleeps == []

    def test_a_held_file_is_not_copied_over_the_copy_it_could_not_read(self, tmp_path):
        path = tmp_path / "freshness.json"
        bucket = FakeBucket({"testnet/freshness.json": b"weeks of history"})
        bucket.failures = [REFUSED]
        kept = _backup(bucket)
        assert not kept.restore(str(path), path.name, hold=True)
        path.write_bytes(b"started again")

        kept.copy_if_changed(str(path), path.name)

        assert bucket.puts == [] and bucket.objects["testnet/freshness.json"] == b"weeks of history"

    @pytest.mark.parametrize(
        ("hold", "copied"), [(True, b"in the bucket"), (False, b"saved since")]
    )
    def test_only_a_held_file_is_kept_back_after_a_restore_it_could_not_write(
        self, tmp_path, monkeypatch, hold, copied
    ):
        path = tmp_path / "freshness.json"
        bucket = FakeBucket({"testnet/freshness.json": b"in the bucket"})
        kept = _backup(bucket)

        with monkeypatch.context() as patched:
            patched.setattr(backup, "_write_atomically", _full_disk)
            assert not kept.restore(str(path), path.name, hold=hold)
        path.write_bytes(b"saved since")

        kept.copy_if_changed(str(path), path.name)

        assert bucket.objects["testnet/freshness.json"] == copied

    def test_a_file_not_held_is_copied_after_a_failed_restore(self, tmp_path):
        path = tmp_path / "indexer_scores.json"
        bucket = FakeBucket()
        bucket.failures = [REFUSED]
        kept = _backup(bucket)
        assert not kept.restore(str(path), path.name)
        path.write_bytes(b"pushed")

        kept.copy_if_changed(str(path), path.name)

        assert bucket.objects["testnet/indexer_scores.json"] == b"pushed"

    def test_a_restored_file_is_not_copied_back(self, tmp_path):
        path = tmp_path / "freshness.json"
        bucket = FakeBucket({"testnet/freshness.json": b"saved"})
        kept = _backup(bucket)
        kept.restore(str(path), path.name)

        kept.copy_if_changed(str(path), path.name)

        assert bucket.puts == []


class TestCopy:
    def test_copies_a_file_only_when_it_changed(self, tmp_path):
        path = tmp_path / "freshness.json"
        bucket = FakeBucket()
        kept = _backup(bucket)

        path.write_bytes(b"first")
        kept.copy_if_changed(str(path), path.name)
        kept.copy_if_changed(str(path), path.name)
        path.write_bytes(b"second")
        kept.copy_if_changed(str(path), path.name)

        assert bucket.puts == ["testnet/freshness.json"] * 2
        assert bucket.objects["testnet/freshness.json"] == b"second"

    def test_a_file_that_fails_its_check_is_not_copied(self, tmp_path, caplog):
        path = tmp_path / "indexer_scores.json"
        path.write_bytes(b"half a fi")
        bucket = FakeBucket({"testnet/indexer_scores.json": b"good"})
        kept = _backup(bucket)

        with caplog.at_level(logging.ERROR, logger="iisa.backup"):
            kept.copy_if_changed(str(path), path.name, json.loads)
        assert bucket.puts == [] and "Not copying" in caplog.records[0].getMessage()

        path.write_bytes(b"[1]")
        kept.copy_if_changed(str(path), path.name, json.loads)
        assert bucket.objects["testnet/indexer_scores.json"] == b"[1]"

    def test_a_missing_file_is_not_copied(self, tmp_path):
        bucket = FakeBucket()

        _backup(bucket).copy_if_changed(str(tmp_path / "freshness.json"), "freshness.json")

        assert bucket.puts == []

    def test_a_failed_copy_is_logged_and_tried_again(self, tmp_path, caplog):
        path = tmp_path / "freshness.json"
        path.write_bytes(b"saved")
        bucket = FakeBucket()
        bucket.failures = [UNAVAILABLE]
        kept = _backup(bucket)

        with caplog.at_level(logging.ERROR, logger="iisa.backup"):
            kept.copy_if_changed(str(path), path.name)
        kept.copy_if_changed(str(path), path.name)

        assert "Could not copy" in caplog.records[0].getMessage()
        assert bucket.objects["testnet/freshness.json"] == b"saved"


def _scores_file() -> bytes:
    """A scores file the service loads, with 2 indexers of different operators and places."""
    records = [
        {
            "indexer": indexer,
            "url": f"https://{indexer[2:8]}.example/",
            "lat_lin_reg_coefficient": 0.012,
            "lat_coefficient_upper_bound": 0.016,
            "lat_normalized_score": 0.7,
            "uptime_score": 0.99,
            "success_rate": 0.99,
            "stake_to_fees": 10_000_000.0,
            "total_query_fees": 10.0,
            "last_known_slashable_stake": 100_000_000e18,
            "org": f"org-{indexer[2:4]}",
            "dst_lat": int(indexer[2:4], 16) / 4,
            "dst_lon": 4.9,
            "computed_at": datetime.now(timezone.utc).isoformat(),
            "dips_info_available": True,
            "dips_min_grt_per_30_days": f'{{"{CHAIN}": "450"}}',
            "dips_min_grt_per_billion_entities_per_30_days": "200",
            "dips_supported_networks": f'["{CHAIN}"]',
        }
        for indexer in (INDEXER, "0x" + "b2" * 20)
    ]
    return json.dumps(records).encode()


def _freshness_file() -> bytes:
    saved: list[dict[str, Any]] = []
    check = Check(indexer=INDEXER, chain=CHAIN, outcome="pass")
    FreshnessStore().apply(MINUTE, [check], saved.append)
    return json.dumps(saved[-1]).encode()


def _copies(client: TestClient) -> Any:
    return client.get("/health").json()["backups"]


SELECTION = {"deployment_id": "QmBackup", "chain_id": CHAIN, "num_candidates": 1}


@pytest.fixture
def service(tmp_path, monkeypatch) -> Iterator[FakeBucket]:
    """A service with no tokens whose cache files sit in ``tmp_path``, backed up to a bucket in
    memory under gs://iisa-test/testnet."""
    for name in ("IISA_PUSH_TOKEN", "IISA_READ_TOKEN", "IISA_REQUIRE_PUSH_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("IISA_FRESHNESS_FILE_PATH", str(tmp_path / "freshness.json"))
    monkeypatch.setenv("IISA_SYNC_STATUS_FILE_PATH", str(tmp_path / "sync_status.json"))
    monkeypatch.setenv("IISA_BACKUP_URL", "gs://iisa-test/testnet")
    monkeypatch.setattr(score_loader, "SCORES_FILE_PATH", str(tmp_path / "indexer_scores.json"))
    bucket = FakeBucket()
    monkeypatch.setattr(backup, "GcsBucket", lambda _name: bucket)
    monkeypatch.setattr(endpoints, "_state", IISAState())
    endpoints.get_settings.cache_clear()
    yield bucket
    endpoints.get_settings.cache_clear()


def _wait_for(condition: Any, seconds: float = 5.0) -> bool:
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.01)
    return True


class TestService:
    def test_startup_restores_missing_files_from_the_bucket(self, service, tmp_path):
        service.objects = {
            "testnet/indexer_scores.json": _scores_file(),
            "testnet/freshness.json": _freshness_file(),
        }

        with TestClient(app) as client:
            selected = client.post("/select-indexers", json=SELECTION)
            freshness = client.get("/freshness").json()

        assert selected.status_code == 200
        assert freshness["last_minute"] == minute_text(MINUTE)
        assert (tmp_path / "freshness.json").read_bytes() == service.objects[
            "testnet/freshness.json"
        ]

    def test_startup_reads_the_volume_before_the_bucket(self, service, tmp_path):
        (tmp_path / "indexer_scores.json").write_bytes(_scores_file())
        (tmp_path / "freshness.json").write_bytes(_freshness_file())

        with TestClient(app) as client:
            assert client.post("/select-indexers", json=SELECTION).status_code == 200

        assert service.gets == []

    def test_startup_copies_what_the_volume_holds(self, service, tmp_path):
        (tmp_path / "indexer_scores.json").write_bytes(_scores_file())
        (tmp_path / "freshness.json").write_bytes(_freshness_file())

        with TestClient(app):
            copied = _wait_for(lambda: len(service.objects) == 2)

        assert copied, service.puts
        assert service.objects["testnet/indexer_scores.json"] == _read(
            tmp_path, "indexer_scores.json"
        )

    def test_a_restored_copy_the_service_cannot_read_is_kept(self, service, tmp_path):
        (tmp_path / "freshness.json").write_bytes(b"{ newer layout, on the disk")
        service.objects = {"testnet/freshness.json": b"{ newer layout, in the bucket"}

        with TestClient(app):
            (tmp_path / "freshness.json").write_bytes(_freshness_file())
            endpoints._state.copy_to_bucket()

        assert service.objects["testnet/freshness.json"] == b"{ newer layout, in the bucket"
        kept = sorted(p.read_bytes() for p in tmp_path.glob("freshness.json.unreadable-*"))
        assert kept == [b"{ newer layout, in the bucket", b"{ newer layout, on the disk"]

    def test_a_freshness_copy_that_could_not_be_written_to_disk_is_kept(
        self, service, tmp_path, monkeypatch
    ):
        history = _freshness_file()
        service.objects = {"testnet/freshness.json": history}

        with monkeypatch.context() as patched:
            patched.setattr(backup, "_write_atomically", _full_disk)
            with TestClient(app):
                (tmp_path / "freshness.json").write_bytes(b"started again")
                endpoints._state.copy_to_bucket()

        assert service.objects["testnet/freshness.json"] == history

    def test_each_file_has_its_own_copy_whatever_it_is_called(self, service, tmp_path, monkeypatch):
        (tmp_path / "a").mkdir()
        (tmp_path / "b").mkdir()
        monkeypatch.setattr(score_loader, "SCORES_FILE_PATH", str(tmp_path / "a" / "state.json"))
        monkeypatch.setenv("IISA_FRESHNESS_FILE_PATH", str(tmp_path / "b" / "state.json"))
        endpoints.get_settings.cache_clear()
        (tmp_path / "a" / "state.json").write_bytes(_scores_file())
        (tmp_path / "b" / "state.json").write_bytes(_freshness_file())

        with TestClient(app):
            assert _wait_for(lambda: len(service.puts) == 2), service.puts

        assert service.objects["testnet/indexer_scores.json"] == _read(tmp_path, "a/state.json")
        assert service.objects["testnet/freshness.json"] == _read(tmp_path, "b/state.json")

    @pytest.mark.parametrize(
        "on_disk",
        [
            _scores_file()[:200],
            b"[]",
            b"{}",
            b'[{"url": "https://a.example/"}]',
            b"\xff\xfe",
            b"\xef\xbb\xbf" + _scores_file(),
        ],
        ids=["cut short", "no rows", "no list", "no indexer", "not text", "byte order mark"],
    )
    def test_scores_that_cannot_be_loaded_never_replace_the_copy(self, service, tmp_path, on_disk):
        (tmp_path / "indexer_scores.json").write_bytes(on_disk)
        service.objects = {"testnet/indexer_scores.json": _scores_file()}
        good = service.objects["testnet/indexer_scores.json"]
        service.failures = [REFUSED]

        with TestClient(app) as client:
            assert client.post("/select-indexers", json=SELECTION).status_code == 503
            endpoints._state.copy_to_bucket()
        assert service.objects["testnet/indexer_scores.json"] == good

        with TestClient(app) as client:
            assert client.post("/select-indexers", json=SELECTION).status_code == 200

    def test_scores_a_push_would_be_refused_with_never_replace_the_copy(self, service, tmp_path):
        (tmp_path / "indexer_scores.json").write_bytes(json.dumps([{"indexer": INDEXER}]).encode())
        good = _scores_file()
        service.objects = {"testnet/indexer_scores.json": good}

        with TestClient(app):
            endpoints._state.copy_to_bucket()

        assert service.objects["testnet/indexer_scores.json"] == good

    def test_a_push_copies_the_scores_even_after_a_failed_restore(self, service, tmp_path):
        service.failures = [REFUSED]

        with TestClient(app) as client:
            refused = client.post("/select-indexers", json=SELECTION)
            pushed = client.post("/scores", json=json.loads(_scores_file()))

        assert refused.status_code == 503 and pushed.status_code == 200
        assert service.objects["testnet/indexer_scores.json"] == _read(
            tmp_path, "indexer_scores.json"
        )

    def test_health_says_how_each_copy_stands(self, service, tmp_path):
        (tmp_path / "indexer_scores.json").write_bytes(_scores_file())

        with TestClient(app) as client:
            assert _wait_for(lambda: _copies(client)["freshness"]["checked_at"])
            before = _copies(client)
            assert before["scores"]["state"] == "current" and before["scores"]["copied_at"]
            assert before["freshness"]["state"] == "pending"
            assert before["freshness"]["copied_at"] is None

            service.failures = [REFUSED]
            assert client.post("/scores", json=json.loads(_scores_file())).status_code == 200
            failing, status = _copies(client)["scores"], client.get("/health").json()["status"]
            endpoints._state.copy_to_bucket()
            recovered = _copies(client)["scores"]

        assert (failing["state"], status) == ("failing", "healthy")
        assert failing["copied_at"] == before["scores"]["copied_at"] < failing["checked_at"]
        assert recovered["state"] == "current" and recovered["copied_at"] > failing["copied_at"]

    def test_health_says_a_copy_could_not_be_restored(self, service, tmp_path):
        service.failures = [REFUSED, REFUSED]

        with TestClient(app) as client:
            (tmp_path / "freshness.json").write_bytes(_freshness_file())
            endpoints._state.copy_to_bucket()
            copies = _copies(client)

        assert (copies["scores"]["state"], copies["freshness"]["state"]) == ("failing", "held")
        assert copies["scores"]["copied_at"] is copies["freshness"]["copied_at"] is None

    def test_health_says_a_restored_copy_could_not_be_loaded(self, service):
        service.objects = {"testnet/indexer_scores.json": b"{}"}

        with TestClient(app) as client:
            endpoints._state.copy_to_bucket()
            assert _copies(client)["scores"]["state"] == "failing"
            assert client.post("/scores", json=json.loads(_scores_file())).status_code == 200
            assert _copies(client)["scores"]["state"] == "current"

    def test_health_says_a_copied_file_is_gone(self, service, tmp_path):
        (tmp_path / "freshness.json").write_bytes(_freshness_file())

        with TestClient(app) as client:
            assert _wait_for(lambda: _copies(client)["freshness"]["state"] == "current")
            (tmp_path / "freshness.json").unlink()
            endpoints._state.copy_to_bucket()
            assert _copies(client)["freshness"]["state"] == "failing"

    def test_health_says_a_copy_broke_in_an_unforeseen_way(self, service, tmp_path):
        with TestClient(app) as client:
            assert _wait_for(lambda: _copies(client)["freshness"]["checked_at"])
            (tmp_path / "freshness.json").write_bytes(_freshness_file())
            service.failures = [ValueError("a newline in the token")]
            with pytest.raises(ValueError, match="newline"):
                endpoints._state.copy_to_bucket()
            assert _copies(client)["freshness"]["state"] == "failing"

    def test_health_answers_while_a_copy_is_stuck(self, service, tmp_path):
        (tmp_path / "indexer_scores.json").write_bytes(_scores_file())
        entered, released = threading.Event(), threading.Event()

        def stuck(_name: str, _data: bytes) -> None:
            entered.set()
            released.wait(10)

        service.put = stuck
        with TestClient(app) as client:
            try:
                assert entered.wait(5)
                started = time.monotonic()
                state = _copies(client)["scores"]["state"]
                took = time.monotonic() - started
            finally:
                released.set()

        assert state == "pending" and took < 5

    def test_health_has_no_backups_when_they_are_off(self, service, monkeypatch):
        monkeypatch.delenv("IISA_BACKUP_URL")
        endpoints.get_settings.cache_clear()

        with TestClient(app) as client:
            assert client.get("/health").json()["backups"] is None

    def test_a_push_succeeds_when_the_bucket_cannot_be_written(self, service, caplog):
        with TestClient(app) as client:
            _wait_for(lambda: len(service.gets) == 2)
            service.failures = [REFUSED] * 10
            with caplog.at_level(logging.ERROR, logger="iisa.backup"):
                pushed = client.post("/scores", json=json.loads(_scores_file()))

        assert pushed.status_code == 200
        assert any("Could not copy" in r.getMessage() for r in caplog.records)


def _read(tmp_path: Any, name: str) -> bytes:
    return bytes((tmp_path / name).read_bytes())
