import typing
import asyncio
import hashlib
import inspect

import numpy as np
import pymongo


def _canonicalize_for_hash(obj) -> bytes:

    r"""Serialize arbitrary kwargs into bytes that are identical for value-equal
    inputs. Numpy arrays are serialized as (shape, dtype, bytes) so that two
    arrays with the same shape, dtype and contents hash identically regardless
    of memory layout."""
    
    if isinstance(obj, np.ndarray):
        return b"ndarray|" + repr(obj.shape).encode() + b"|" + obj.dtype.str.encode() + b"|" + obj.tobytes()
    
    if isinstance(obj, dict):
        parts = [b"dict|"]
        for k in sorted(obj.keys(), key=lambda x: repr(x)):
            parts.append(repr(k).encode())
            parts.append(b":")
            parts.append(_canonicalize_for_hash(obj[k]))
            parts.append(b";")
        return b"".join(parts)
    
    if isinstance(obj, (list, tuple)):
        head = b"list|" if isinstance(obj, list) else b"tuple|"
        return head + b",".join(_canonicalize_for_hash(x) for x in obj)
    
    return repr(obj).encode()


def compute_extract_hashes(
    extract_fn_factory: typing.Callable,
    extract_fn_kwargs: dict,
) -> tuple[str, str]:
    
    r"""Central hash computation used to tag cache entries.
    `code_hash` is derived from the Python file of `extract_fn_factory`,
    so any edit to its file busts the cache.
    `kwargs_hash` is derived from a canonicalized repr of
    `extract_fn_kwargs`, which are passed to `extract_fn_factory`."""
    
    source_file = inspect.getfile(extract_fn_factory)
    with open(source_file, "rb") as f:
        source = f.read()
    code_hash = hashlib.sha256(source).hexdigest()[:16]

    blob = _canonicalize_for_hash(extract_fn_kwargs)
    kwargs_hash = hashlib.sha256(blob).hexdigest()[:16]

    return code_hash, kwargs_hash


class _DocDone:
    r"""Sentinel marker pushed onto `cache_queue` after a document's pic_keys
    have all been sunk. Lets `cache_writer` tick a per-document progress bar
    without counting pictures."""
    __slots__ = ("had_writes",)
    def __init__(self, had_writes: bool):
        self.had_writes = had_writes


def get_cache_sink(
    loop: asyncio.AbstractEventLoop,
    cache_queue: asyncio.Queue,
    opt, # reads `extract_code_hash` and `extract_kwargs_hash` off `opt`
) -> typing.Callable:

    r"""Builds a thread-safe, fire-and-forget `cache_sink(pictures_id, pic_key,
    extracted)` that packages the cache entry and schedules it onto the event
    loop via `call_soon_threadsafe`. Consumer threads never block.
    The returned callable has a `doc_done(had_writes)` attribute that pushes
    a per-document completion marker onto the same queue."""

    def cache_sink(pictures_id, pic_key: str, extracted: dict) -> None:
        entry = {
            "pictures_id": pictures_id,
            "picture_key": pic_key.removeprefix("pictures."),
            "extract_code_hash": opt.extract_code_hash,
            "extract_kwargs_hash": opt.extract_kwargs_hash,
            "extracted": extracted,
        }
        loop.call_soon_threadsafe(cache_queue.put_nowait, entry)

    def doc_done(had_writes: bool) -> None:
        loop.call_soon_threadsafe(cache_queue.put_nowait, _DocDone(had_writes))

    cache_sink.doc_done = doc_done

    return cache_sink


def get_cache_writer(
    loop: asyncio.AbstractEventLoop,
    cache_queue: asyncio.Queue,
    cache_coll: pymongo.asynchronous.collection.AsyncCollection,
    opt, # reads `n_semaphore_cache_writer` off `opt`
    batch_size: int = 100, # pictures
    batch_timeout: float = 0.5, # seconds
    on_doc_done: typing.Callable[[bool], None] = None, # called with `had_writes` once per document
) -> typing.Callable:

    r"""Drains `cache_queue` and writes batches to `cache_coll` via
    `insert_many`. Flushes when `batch_size` entries have accumulated or
    `batch_timeout` seconds have elapsed since the first entry in the current
    batch. Up to `opt.n_semaphore_cache_writer` writes can be in-flight
    concurrently. `_DocDone` markers bypass the batch and trigger
    `on_doc_done(had_writes)`. Exits when `cache_queue` yields `None`."""

    sem = asyncio.Semaphore(opt.n_semaphore_cache_writer)

    async def _flush(batch: list[dict]):
        async with sem:
            await cache_coll.insert_many(batch)

    async def cache_writer():
        flush_tasks = []
        batch = []
        while True:
            if batch:
                try:
                    entry = await asyncio.wait_for(cache_queue.get(), timeout=max(0.0, deadline-loop.time()))
                except asyncio.TimeoutError:
                    flush_tasks.append(asyncio.create_task(_flush(batch)))
                    batch = []
                    continue
            else:
                entry = await cache_queue.get()

            if entry is None:
                if batch:
                    flush_tasks.append(asyncio.create_task(_flush(batch)))
                break
            if isinstance(entry, _DocDone):
                if on_doc_done is not None:
                    on_doc_done(entry.had_writes)
                continue

            was_empty = not batch
            batch.append(entry)
            if was_empty:
                deadline = loop.time() + batch_timeout
            elif len(batch) >= batch_size:
                flush_tasks.append(asyncio.create_task(_flush(batch)))
                batch = []

        await asyncio.gather(*flush_tasks)

    return cache_writer
