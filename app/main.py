"""Resumable chunked upload service for incident diagnostic packages.

Flow:
  1. POST /api/tasks            create a task with filename, size, sha256
  2. PUT  /api/tasks/{id}/chunks/{i}   upload 1 MiB chunks (idempotent)
  3. POST /api/tasks/{id}/finalize     verify chunks+size+sha256, then publish
  4. GET  /api/tasks/{id}/download     download the published package

Safety properties:
  * every chunk has its own cross-process lock; its DB record and its file
    change as one unit, so finalize never observes a half-committed chunk
    and a chunk acknowledged with 200 is always part of the resumable
    progress;
  * a recorded chunk is immutable in content: re-uploading identical bytes
    is idempotent (and heals a lost/corrupt file), different bytes are
    rejected with 409 and the original chunk is kept;
  * a chunk counts as received only when it is both recorded and present on
    disk; a crashed upload's row is never silently discarded, so the same
    content can be re-sent and different content remains rejected;
  * finalization is serialized per task across processes with an flock, the
    published file appears only via an atomic rename after full
    size+sha256 verification, so a crash or a disk error can never publish a
    partial file and two processes can never produce two different products;
  * all state lives in SQLite (WAL) and on disk, so restarts resume cleanly
    and already published packages stay downloadable.
"""
from __future__ import annotations

import hashlib
import os
import re
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

from . import storage as storage_mod
from .db import connect, init_db
from .storage import Storage

CHUNK_SIZE = 1024 * 1024  # 1 MiB
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
STATIC_DIR = Path(__file__).resolve().parent / "static"
READ_BUF = 1024 * 1024


class CreateTask(BaseModel):
    filename: str = Field(min_length=1, max_length=255)
    size: int = Field(ge=0)
    sha256: str


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sanitize_filename(name: str) -> str:
    name = name.replace("\\", "/").split("/")[-1].strip().strip("\x00")
    return (name or "package.bin")[:200]


def _expected_chunk_size(task, index: int) -> int:
    if index < task["total_chunks"] - 1:
        return task["chunk_size"]
    return task["size"] - task["chunk_size"] * (task["total_chunks"] - 1)


def _file_sha256(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            buf = f.read(READ_BUF)
            if not buf:
                break
            digest.update(buf)
    return digest.hexdigest()


def _assemble(storage, task_id: str, total_chunks: int, hashes: dict, tmp) -> int | None:
    """Copy chunks 0..n-1 into *tmp* and fsync it.

    Returns the index of the first chunk whose bytes are missing or do not
    match the digest recorded for it, or None on success.
    """
    with open(tmp, "wb") as out:
        for i in range(total_chunks):
            chunk_hash = hashlib.sha256()
            try:
                with open(storage.chunk_path(task_id, i), "rb") as f:
                    while True:
                        buf = f.read(READ_BUF)
                        if not buf:
                            break
                        out.write(buf)
                        chunk_hash.update(buf)
            except FileNotFoundError:
                return i
            if chunk_hash.hexdigest() != hashes[i]:
                return i
        out.flush()
        os.fsync(out.fileno())
    return None


def create_app(data_dir=None) -> FastAPI:
    data_dir = Path(data_dir or os.environ.get("DATA_DIR", "data")).resolve()
    storage = Storage(data_dir)
    storage.ensure_dirs()
    init_db(storage.db_path)
    storage.cleanup_stale_tmp()

    app = FastAPI(title="Incident Package Uploader")

    # ------------------------------------------------------------- helpers
    def get_task_or_404(conn, task_id: str):
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "task not found")
        return row

    def status_payload(conn, task) -> dict:
        rows = conn.execute(
            "SELECT chunk_index FROM chunks WHERE task_id = ? ORDER BY chunk_index",
            (task["id"],),
        ).fetchall()
        # A chunk only counts as received when it is both recorded and its
        # bytes are on disk; a row whose file is gone (crash / external
        # damage) must show up as missing so the browser can re-upload it.
        received = [
            r["chunk_index"]
            for r in rows
            if storage.chunk_path(task["id"], r["chunk_index"]).exists()
        ]
        received_set = set(received)
        missing = [i for i in range(task["total_chunks"]) if i not in received_set]
        payload = {
            "task_id": task["id"],
            "filename": task["filename"],
            "size": task["size"],
            "sha256": task["sha256"],
            "chunk_size": task["chunk_size"],
            "total_chunks": task["total_chunks"],
            "received_count": len(received),
            "received_chunks": received,
            "missing_chunks": missing,
            "state": task["state"],
            "created_at": task["created_at"],
            "published_at": task["published_at"],
        }
        if task["state"] == "published":
            payload["download_url"] = f"/api/tasks/{task['id']}/download"
        return payload

    # ------------------------------------------------------------- API
    @app.get("/api/health")
    def health():
        return {"ok": True}

    @app.post("/api/tasks", status_code=201)
    def create_task(body: CreateTask):
        sha = body.sha256.lower()
        if not SHA256_RE.match(sha):
            raise HTTPException(400, "sha256 must be 64 hex characters")
        total_chunks = (body.size + CHUNK_SIZE - 1) // CHUNK_SIZE
        task_id = uuid.uuid4().hex
        conn = connect(storage.db_path)
        try:
            conn.execute(
                "INSERT INTO tasks (id, filename, size, sha256, chunk_size,"
                " total_chunks, state, created_at) VALUES (?,?,?,?,?,?, 'uploading', ?)",
                (
                    task_id,
                    _sanitize_filename(body.filename),
                    body.size,
                    sha,
                    CHUNK_SIZE,
                    total_chunks,
                    _now_iso(),
                ),
            )
            task = get_task_or_404(conn, task_id)
            return JSONResponse(status_code=201, content=status_payload(conn, task))
        finally:
            conn.close()

    @app.get("/api/tasks")
    def list_tasks():
        conn = connect(storage.db_path)
        try:
            rows = conn.execute(
                "SELECT * FROM tasks ORDER BY created_at DESC"
            ).fetchall()
            tasks = []
            for r in rows:
                # Count only chunks that are both recorded and on disk, so
                # the list never claims a lost chunk is still received.
                received = sum(
                    1
                    for c in conn.execute(
                        "SELECT chunk_index FROM chunks WHERE task_id = ?",
                        (r["id"],),
                    ).fetchall()
                    if storage.chunk_path(r["id"], c["chunk_index"]).exists()
                )
                tasks.append(
                    {
                        "task_id": r["id"],
                        "filename": r["filename"],
                        "size": r["size"],
                        "sha256": r["sha256"],
                        "total_chunks": r["total_chunks"],
                        "received_count": received,
                        "state": r["state"],
                        "created_at": r["created_at"],
                        "published_at": r["published_at"],
                    }
                )
            return {"tasks": tasks}
        finally:
            conn.close()

    @app.get("/api/tasks/{task_id}")
    def get_task(task_id: str):
        conn = connect(storage.db_path)
        try:
            return status_payload(conn, get_task_or_404(conn, task_id))
        finally:
            conn.close()

    @app.put("/api/tasks/{task_id}/chunks/{index}")
    async def put_chunk(task_id: str, index: int, request: Request):
        data = await request.body()
        # Chunk commit does blocking disk I/O and holds a cross-process lock;
        # run it off the event loop so concurrent finalize requests (and the
        # other upload requests served by this process) keep making progress.
        return await run_in_threadpool(_commit_chunk, task_id, index, data)

    def _commit_chunk(task_id: str, index: int, data: bytes):
        conn = connect(storage.db_path)
        try:
            task = get_task_or_404(conn, task_id)
            if task["state"] != "uploading":
                raise HTTPException(
                    409, f"task is '{task['state']}'; not accepting chunks"
                )
            if not 0 <= index < task["total_chunks"]:
                raise HTTPException(400, "chunk index out of range")
            expected = _expected_chunk_size(task, index)
            if len(data) != expected:
                raise HTTPException(
                    400, f"chunk size mismatch: expected {expected}, got {len(data)}"
                )

            digest = hashlib.sha256(data).hexdigest()
            final_path = storage.chunk_path(task_id, index)
            final_path.parent.mkdir(parents=True, exist_ok=True)

            # Serialize all commits of *this chunk* across processes/threads.
            # A chunk's row and file then change as one unit: finalize can
            # never observe a half-committed chunk (which used to make it
            # report missing, drop the row, and overwrite the original with a
            # later different-content upload). It also makes the
            # content-conflict check and the file write atomic, so a rejected
            # upload can never touch the original chunk.
            with storage_mod.exclusive_lock(
                storage.chunk_lock_path(task_id, index)
            ):
                # Re-read state under the chunk lock: finalize may have
                # published the task while this request was waiting.
                task = get_task_or_404(conn, task_id)
                if task["state"] != "uploading":
                    raise HTTPException(
                        409, f"task is '{task['state']}'; not accepting chunks"
                    )
                row = conn.execute(
                    "SELECT sha256 FROM chunks WHERE task_id = ? AND chunk_index = ?",
                    (task_id, index),
                ).fetchone()
                row_before = row is not None
                inserted = False

                if row is not None and row["sha256"] != digest:
                    # Different content for an already recorded chunk: reject
                    # and leave the recorded chunk (and its file) untouched.
                    raise HTTPException(
                        409,
                        "chunk already exists with different content;"
                        " original chunk kept",
                    )

                if row is not None and final_path.exists():
                    try:
                        file_digest = _file_sha256(final_path)
                    except OSError:
                        file_digest = None
                    if file_digest == digest:
                        return {
                            "status": "ok",
                            "index": index,
                            "deduplicated": True,
                        }
                    # Row matches but the bytes on disk are missing/corrupt
                    # (crash, external damage): heal with the identical
                    # content instead of making the chunk permanently stuck.
                    stale_file = True
                else:
                    stale_file = False

                try:
                    tmp = storage_mod.write_temp(storage.tmp_dir, data)
                except OSError as exc:
                    raise HTTPException(500, f"disk write failed: {exc}")

                try:
                    if row is None:
                        try:
                            conn.execute(
                                "INSERT INTO chunks"
                                " (task_id, chunk_index, sha256, size)"
                                " VALUES (?,?,?,?)",
                                (task_id, index, digest, len(data)),
                            )
                            inserted = True
                            row = conn.execute(
                                "SELECT sha256 FROM chunks"
                                " WHERE task_id = ? AND chunk_index = ?",
                                (task_id, index),
                            ).fetchone()
                        except sqlite3.IntegrityError:
                            # Defensive: a writer that does not take the chunk
                            # lock (older version) raced us. Honour whichever
                            # content is already recorded; the file has not
                            # been touched yet.
                            row = conn.execute(
                                "SELECT sha256 FROM chunks"
                                " WHERE task_id = ? AND chunk_index = ?",
                                (task_id, index),
                            ).fetchone()
                            if row is None or row["sha256"] != digest:
                                storage_mod.unlink_quiet(tmp)
                                raise HTTPException(
                                    409,
                                    "chunk already exists with different content;"
                                    " original chunk kept",
                                )
                    storage_mod.replace(str(tmp), str(final_path))
                    storage_mod.fsync_dir(final_path.parent)
                except OSError as exc:
                    # The bytes never made it to the final path. If this
                    # request created the row, remove it (and any stray
                    # file) so the chunk is cleanly retryable; a pre-existing
                    # record is authoritative and stays, so the same content
                    # can heal it while different content remains rejected.
                    # A stale/corrupt file that could not be healed is
                    # removed as well, so status truthfully shows it missing.
                    if inserted:
                        conn.execute(
                            "DELETE FROM chunks"
                            " WHERE task_id = ? AND chunk_index = ?",
                            (task_id, index),
                        )
                    if inserted or stale_file:
                        storage_mod.unlink_quiet(final_path)
                    storage_mod.unlink_quiet(tmp)
                    raise HTTPException(500, f"disk write failed: {exc}")

                return {
                    "status": "ok",
                    "index": index,
                    # Mirrors the HTTP API contract: the first successful
                    # commit of a chunk is not a dedup hit, an identical
                    # re-upload (including a heal) is.
                    "deduplicated": bool(row_before),
                }
        finally:
            conn.close()

    def _invalidate_unusable_chunk(task_id: str, index: int, expected: str):
        """Discard a chunk file whose bytes are gone/corrupt, under its lock.

        The DB row (and therefore the expected chunk digest) is deliberately
        kept: it is the only record of what this chunk must contain, so a
        later different-content upload is still rejected with 409 while an
        identical re-upload can heal the file. Status/finalize report the
        chunk as missing because its file is absent.

        Re-checks the file while holding the per-chunk lock so a concurrent
        upload that just healed the chunk is never discarded. Returns True if
        the chunk must be re-uploaded.
        """
        with storage_mod.exclusive_lock(storage.chunk_lock_path(task_id, index)):
            path = storage.chunk_path(task_id, index)
            try:
                digest = _file_sha256(path) if path.exists() else None
            except OSError:
                digest = None
            if digest == expected:
                return False
            if path.exists():
                storage_mod.unlink_quiet(path)
            return True

    @app.post("/api/tasks/{task_id}/finalize")
    def finalize(task_id: str):
        # Serialize finalization of this task across all service processes.
        with storage_mod.exclusive_lock(storage.lock_path(task_id)):
            conn = connect(storage.db_path)
            try:
                task = get_task_or_404(conn, task_id)
                if task["state"] == "published":
                    return {
                        "state": "published",
                        "download_url": f"/api/tasks/{task_id}/download",
                        "detail": "already published",
                    }
                if task["state"] == "failed":
                    raise HTTPException(
                        409,
                        "task previously failed digest verification;"
                        " please create a new task",
                    )

                # Determine what is actually on disk. The per-chunk lock
                # makes this check consistent with in-flight uploads: a
                # chunk upload either has fully committed (row + file) or
                # has not started, so a 200-acknowledged chunk is never
                # reported missing, and no recorded digest is dropped.
                missing = []
                for i in range(task["total_chunks"]):
                    with storage_mod.exclusive_lock(
                        storage.chunk_lock_path(task_id, i)
                    ):
                        path = storage.chunk_path(task_id, i)
                        row = conn.execute(
                            "SELECT sha256 FROM chunks"
                            " WHERE task_id = ? AND chunk_index = ?",
                            (task_id, i),
                        ).fetchone()
                        if row is None or not path.exists():
                            # Row without a file can only be a crashed or
                            # failed upload (the chunk lock excludes a live
                            # writer). Re-upload of the same content heals
                            # it; the recorded digest keeps different content
                            # rejected.
                            missing.append(i)
                if missing:
                    return JSONResponse(
                        status_code=409,
                        content={
                            "state": "uploading",
                            "missing_chunks": missing,
                            "detail": "chunks missing; upload them and finalize again",
                        },
                    )

                hashes = {}
                for i in range(task["total_chunks"]):
                    hashes[i] = conn.execute(
                        "SELECT sha256 FROM chunks"
                        " WHERE task_id = ? AND chunk_index = ?",
                        (task_id, i),
                    ).fetchone()["sha256"]

                # Assemble into a temp file; rename to the published path
                # only AFTER size+sha256 verification passes. If a chunk
                # file is corrupt/missing it is invalidated (under its lock,
                # re-checking the bytes) and reported missing; if it was
                # concurrently healed with identical content, rebuild.
                tmp = None
                corrupt = None
                try:
                    for _attempt in range(4):
                        tmp = storage.tmp_dir / f".pub-{uuid.uuid4().hex}"
                        corrupt = _assemble(
                            storage, task_id, task["total_chunks"], hashes, tmp
                        )
                        if corrupt is None:
                            break
                        storage_mod.unlink_quiet(tmp)
                        tmp = None
                        if _invalidate_unusable_chunk(
                            task_id, corrupt, hashes[corrupt]
                        ):
                            return JSONResponse(
                                status_code=409,
                                content={
                                    "state": "uploading",
                                    "missing_chunks": [corrupt],
                                    "detail": "chunk corrupted on disk;"
                                    " please re-upload it",
                                },
                            )
                        # Chunk was healed in the meantime: rebuild from top.
                    if tmp is None:
                        return JSONResponse(
                            status_code=409,
                            content={
                                "state": "uploading",
                                "missing_chunks": [],
                                "detail": "chunks changed during verification;"
                                " please finalize again",
                            },
                        )
                except OSError as exc:
                    if tmp is not None:
                        storage_mod.unlink_quiet(tmp)
                    raise HTTPException(500, f"disk write failed: {exc}")

                with open(tmp, "rb") as f:
                    total = 0
                    digest = hashlib.sha256()
                    while True:
                        buf = f.read(READ_BUF)
                        if not buf:
                            break
                        digest.update(buf)
                        total += len(buf)

                actual = digest.hexdigest()
                if total != task["size"] or actual != task["sha256"]:
                    storage_mod.unlink_quiet(tmp)
                    conn.execute(
                        "UPDATE tasks SET state = 'failed' WHERE id = ?", (task_id,)
                    )
                    return JSONResponse(
                        status_code=409,
                        content={
                            "state": "failed",
                            "expected_sha256": task["sha256"],
                            "actual_sha256": actual,
                            "expected_size": task["size"],
                            "actual_size": total,
                            "detail": "size or sha256 mismatch; task rejected,"
                            " please create a new task",
                        },
                    )

                # Verification passed: atomically publish, then record state.
                published_path = storage.published_path(task_id)
                published_path.parent.mkdir(parents=True, exist_ok=True)
                try:
                    storage_mod.replace(str(tmp), str(published_path))
                    storage_mod.fsync_dir(published_path.parent)
                except OSError as exc:
                    storage_mod.unlink_quiet(tmp)
                    raise HTTPException(500, f"disk write failed: {exc}")

                conn.execute(
                    "UPDATE tasks SET state = 'published', published_at = ?"
                    " WHERE id = ?",
                    (_now_iso(), task_id),
                )
                return {
                    "state": "published",
                    "download_url": f"/api/tasks/{task_id}/download",
                }
            finally:
                conn.close()

    @app.get("/api/tasks/{task_id}/download")
    def download(task_id: str):
        conn = connect(storage.db_path)
        try:
            task = get_task_or_404(conn, task_id)
        finally:
            conn.close()
        if task["state"] != "published":
            raise HTTPException(409, f"task is '{task['state']}'; not downloadable")
        path = storage.published_path(task_id)
        if not path.exists():
            raise HTTPException(500, "published file missing on disk")
        return FileResponse(
            str(path),
            filename=task["filename"],
            media_type="application/octet-stream",
        )

    @app.get("/", response_class=HTMLResponse)
    def index_page():
        return HTMLResponse(
            (STATIC_DIR / "index.html").read_text(encoding="utf-8")
        )

    return app


app = create_app()
