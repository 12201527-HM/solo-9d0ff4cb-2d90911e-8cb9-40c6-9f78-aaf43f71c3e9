"""Live multi-process tests: two uvicorn processes share one data dir.

Covers: concurrent chunk uploads (incl. duplicate and conflicting content),
concurrent finalize from both processes, kill/restart mid-upload, and that
published packages remain downloadable after restarts.

Run:  .venv/bin/python -m pytest tests/test_live.py -v
"""
import hashlib
import os
import random
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
CHUNK = 1024 * 1024


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, data_dir: Path, log_dir: Path):
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        env = dict(os.environ, DATA_DIR=str(data_dir), PYTHONPATH=str(ROOT))
        self.log = open(log_dir / f"server-{self.port}.log", "wb")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(self.port)],
            env=env, cwd=str(ROOT), stdout=self.log, stderr=subprocess.STDOUT,
        )

    def wait_ready(self, timeout=30.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"server on {self.port} exited early")
            try:
                if httpx.get(self.base + "/api/health", timeout=1).status_code == 200:
                    return
            except Exception:
                pass
            time.sleep(0.2)
        raise TimeoutError(f"server on {self.port} not ready")

    def kill(self):
        self.proc.kill()
        self.proc.wait()
        self.log.close()

    def stop(self):
        self.proc.terminate()
        self.proc.wait(timeout=10)
        self.log.close()


def sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def create_task(client: httpx.Client, base: str, data: bytes) -> str:
    r = client.post(f"{base}/api/tasks", json={
        "filename": "diag.tar.gz", "size": len(data), "sha256": sha256(data)})
    assert r.status_code == 201, r.text
    return r.json()["task_id"]


def put_chunk(client: httpx.Client, base: str, tid: str, i: int, payload: bytes):
    return client.put(f"{base}/api/tasks/{tid}/chunks/{i}", content=payload)


def test_two_processes_concurrent_upload_and_finalize(tmp_path):
    data_dir = tmp_path / "data"
    s1, s2 = Server(data_dir, tmp_path), Server(data_dir, tmp_path)
    try:
        s1.wait_ready()
        s2.wait_ready()
        data = random.Random(7).randbytes(5 * CHUNK + 999)  # 6 chunks
        chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]

        with httpx.Client(timeout=30) as client:
            tid = create_task(client, s1.base, data)

            # 两个进程并发上传：正常分块 + 同内容重复分块
            jobs = []
            for i, c in enumerate(chunks):
                jobs.append((s1.base if i % 2 == 0 else s2.base, i, c))
            # 同内容重传（打到另一个进程）
            for i in range(3):
                jobs.append((s2.base if i % 2 == 0 else s1.base, i, chunks[i]))

            def send(job):
                base, i, payload = job
                return put_chunk(client, base, tid, i, payload)

            with ThreadPoolExecutor(max_workers=9) as ex:
                results = list(ex.map(send, jobs))
            assert all(r.status_code == 200 for r in results), \
                [r.text for r in results]

            st = client.get(f"{s2.base}/api/tasks/{tid}").json()
            assert st["received_count"] == 6 and st["missing_chunks"] == []

            # 异内容重传：拒绝且保留原块
            evil = bytearray(chunks[0])
            evil[0] ^= 0xFF
            r = put_chunk(client, s2.base, tid, 0, bytes(evil))
            assert r.status_code == 409

            # 两个进程并发提交同一任务
            with ThreadPoolExecutor(max_workers=2) as ex:
                futs = [ex.submit(client.post, f"{b}/api/tasks/{tid}/finalize")
                        for b in (s1.base, s2.base)]
                finals = [f.result() for f in futs]
            assert all(r.status_code == 200 for r in finals), \
                [r.text for r in finals]
            assert all(r.json()["state"] == "published" for r in finals)

            # 两个进程下载到的成品一致且正确；磁盘上只有一份成品
            for base in (s1.base, s2.base):
                dl = client.get(f"{base}/api/tasks/{tid}/download")
                assert dl.status_code == 200 and dl.content == data
            published = list((data_dir / "published").iterdir())
            assert len(published) == 1
            assert published[0].read_bytes() == data
    finally:
        s1.stop()
        s2.stop()


def test_kill_restart_mid_upload_and_published_survives(tmp_path):
    data_dir = tmp_path / "data"
    data = random.Random(11).randbytes(3 * CHUNK + 1)  # 4 chunks
    chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]

    s1 = Server(data_dir, tmp_path)
    s1.wait_ready()
    with httpx.Client(timeout=30) as client:
        tid = create_task(client, s1.base, data)
        assert put_chunk(client, s1.base, tid, 0, chunks[0]).status_code == 200
        assert put_chunk(client, s1.base, tid, 1, chunks[1]).status_code == 200
    s1.kill()  # 模拟进程崩溃（kill -9）

    s2 = Server(data_dir, tmp_path)
    try:
        s2.wait_ready()
        with httpx.Client(timeout=30) as client:
            st = client.get(f"{s2.base}/api/tasks/{tid}").json()
            assert st["received_chunks"] == [0, 1]  # 已收分块保留
            assert put_chunk(client, s2.base, tid, 2, chunks[2]).status_code == 200
            assert put_chunk(client, s2.base, tid, 3, chunks[3]).status_code == 200
            r = client.post(f"{s2.base}/api/tasks/{tid}/finalize")
            assert r.status_code == 200 and r.json()["state"] == "published"
    finally:
        s2.kill()  # 发布后再崩溃

    s3 = Server(data_dir, tmp_path)
    try:
        s3.wait_ready()
        with httpx.Client(timeout=30) as client:
            dl = client.get(f"{s3.base}/api/tasks/{tid}/download")
            assert dl.status_code == 200 and dl.content == data  # 已发布仍可下载
    finally:
        s3.stop()


def test_concurrent_duplicate_same_chunk_across_processes(tmp_path):
    """Same chunk, same content, raced from two processes: all 200, one record."""
    data_dir = tmp_path / "data"
    s1, s2 = Server(data_dir, tmp_path), Server(data_dir, tmp_path)
    try:
        s1.wait_ready()
        s2.wait_ready()
        data = random.Random(3).randbytes(CHUNK)
        with httpx.Client(timeout=30) as client:
            tid = create_task(client, s1.base, data)
            with ThreadPoolExecutor(max_workers=2) as ex:
                r1 = ex.submit(put_chunk, client, s1.base, tid, 0, data)
                r2 = ex.submit(put_chunk, client, s2.base, tid, 0, data)
                results = [r1.result(), r2.result()]
            assert all(r.status_code == 200 for r in results)
            st = client.get(f"{s1.base}/api/tasks/{tid}").json()
            assert st["received_chunks"] == [0]
            assert client.post(f"{s2.base}/api/tasks/{tid}/finalize").json()[
                "state"] == "published"
            assert client.get(f"{s1.base}/api/tasks/{tid}/download").content == data
    finally:
        s1.stop()
        s2.stop()


def test_cross_process_finalize_never_loses_acknowledged_chunks(tmp_path):
    """finalize on one process while the other commits chunks.

    Any chunk PUT that returned 200 must be part of the resumable progress:
    after all uploads finish, status must show every chunk and finalize must
    publish. This is the cross-process version of the incident (finalize
    reports missing -> upload returns 200 -> page still shows missing).
    """
    data_dir = tmp_path / "data"
    s1, s2 = Server(data_dir, tmp_path), Server(data_dir, tmp_path)
    try:
        s1.wait_ready()
        s2.wait_ready()
        data = random.Random(21).randbytes(8 * CHUNK + 17)  # 9 chunks
        chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]
        with httpx.Client(timeout=60) as client:
            tid = create_task(client, s1.base, data)
            stop = False
            finalize_results = []

            def hammer_finalize():
                n = 0
                while not stop:
                    base = s1.base if n % 2 == 0 else s2.base
                    r = client.post(f"{base}/api/tasks/{tid}/finalize")
                    finalize_results.append(r)
                    assert r.status_code in (200, 409), r.text
                    n += 1

            with ThreadPoolExecutor(max_workers=1) as ex:
                fut = ex.submit(hammer_finalize)
                try:
                    # Upload each chunk from alternating processes while
                    # finalize keeps racing them.
                    for i, c in enumerate(chunks):
                        base = s2.base if i % 2 == 0 else s1.base
                        r = put_chunk(client, base, tid, i, c)
                        assert r.status_code == 200, (i, r.text)
                finally:
                    stop = True
                    fut.result()

            for base in (s1.base, s2.base):
                st = client.get(f"{base}/api/tasks/{tid}").json()
                assert st["received_count"] == len(chunks)
                assert st["missing_chunks"] == []

            r = client.post(f"{s2.base}/api/tasks/{tid}/finalize")
            assert r.status_code == 200 and r.json()["state"] == "published"
            dl = client.get(f"{s1.base}/api/tasks/{tid}/download")
            assert dl.status_code == 200 and dl.content == data
    finally:
        s1.stop()
        s2.stop()


def test_cross_process_lost_chunk_file_reported_and_reuploaded(tmp_path):
    """A chunk file lost on disk (crash/external damage) is reported missing
    by the other process, can be re-uploaded, and finalize then publishes."""
    data_dir = tmp_path / "data"
    s1, s2 = Server(data_dir, tmp_path), Server(data_dir, tmp_path)
    try:
        s1.wait_ready()
        s2.wait_ready()
        data = random.Random(31).randbytes(4 * CHUNK + 3)  # 5 chunks
        chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]
        with httpx.Client(timeout=30) as client:
            tid = create_task(client, s1.base, data)
            for i, c in enumerate(chunks):
                assert put_chunk(client, s1.base, tid, i, c).status_code == 200

            # Lose chunk 3's bytes while both processes keep running.
            (data_dir / "chunks" / tid / "00000003.part").unlink()

            st = client.get(f"{s2.base}/api/tasks/{tid}").json()
            assert st["missing_chunks"] == [3]
            assert st["received_chunks"] == [0, 1, 2, 4]

            r = client.post(f"{s1.base}/api/tasks/{tid}/finalize")
            assert r.status_code == 409
            assert r.json()["missing_chunks"] == [3]

            # Different content is rejected and does not create a chunk.
            evil = bytearray(chunks[3])
            evil[0] ^= 0xFF
            assert put_chunk(client, s2.base, tid, 3, bytes(evil)).status_code == 409
            assert not (data_dir / "chunks" / tid / "00000003.part").exists()

            assert put_chunk(client, s2.base, tid, 3, chunks[3]).status_code == 200
            r = client.post(f"{s2.base}/api/tasks/{tid}/finalize")
            assert r.status_code == 200 and r.json()["state"] == "published"
            dl = client.get(f"{s1.base}/api/tasks/{tid}/download")
            assert dl.status_code == 200 and dl.content == data
    finally:
        s1.stop()
        s2.stop()


def test_kill_during_finalize_then_retry_publishes_verified_package(tmp_path):
    """kill -9 while finalize assembles the package: no partial product is
    downloadable; after restart finalize either reports already published or
    succeeds, and the download always matches the declared sha256."""
    data_dir = tmp_path / "data"
    data = random.Random(41).randbytes(24 * CHUNK + 5)  # 25 chunks, ~24 MiB
    chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]

    s1 = Server(data_dir, tmp_path)
    s1.wait_ready()
    try:
        with httpx.Client(timeout=120) as client:
            tid = create_task(client, s1.base, data)
            for i, c in enumerate(chunks):
                assert put_chunk(client, s1.base, tid, i, c).status_code == 200
            # Start finalize and kill the process while it is assembling.
            with ThreadPoolExecutor(max_workers=1) as ex:
                fut = ex.submit(
                    client.post, f"{s1.base}/api/tasks/{tid}/finalize")
                time.sleep(0.15)
                s1.proc.kill()
                s1.proc.wait()
                try:
                    fut.result(timeout=10)
                except Exception:
                    pass
    finally:
        s1.kill()

    published = data_dir / "published" / tid
    if published.exists():
        # If the rename won the race, it must already be the complete file.
        assert published.read_bytes() == data

    s2 = Server(data_dir, tmp_path)
    try:
        s2.wait_ready()
        with httpx.Client(timeout=120) as client:
            st = client.get(f"{s2.base}/api/tasks/{tid}").json()
            # Chunks acknowledged before the kill stay part of the progress.
            assert st["missing_chunks"] == []
            r = client.post(f"{s2.base}/api/tasks/{tid}/finalize")
            assert r.status_code == 200 and r.json()["state"] == "published"
            assert sha256(client.get(
                f"{s2.base}/api/tasks/{tid}/download").content) == sha256(data)
    finally:
        s2.stop()
