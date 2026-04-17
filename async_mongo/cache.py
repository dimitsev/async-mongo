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


def get_cache_sink(
    loop: asyncio.AbstractEventLoop,
    cache_queue: asyncio.Queue,
    extract_code_hash: str,
    extract_kwargs_hash: str,
) -> typing.Callable:
    
    r"""Builds a thread-safe, fire-and-forget `cache_sink(pictures_id, pic_key,
    extracted)` that packages the cache entry and schedules it onto the event
    loop via `call_soon_threadsafe`. Consumer threads never block."""

    def cache_sink(pictures_id, pic_key: str, extracted: dict) -> None:
        entry = {
            "pictures_id": pictures_id,
            "picture_key": pic_key.removeprefix("pictures."),
            "extract_code_hash": extract_code_hash,
            "extract_kwargs_hash": extract_kwargs_hash,
            "extracted": extracted,
        }
        loop.call_soon_threadsafe(cache_queue.put_nowait, entry)

    return cache_sink


def get_cache_writer(
    loop: asyncio.AbstractEventLoop,
    cache_queue: asyncio.Queue,
    cache_coll: pymongo.asynchronous.collection.AsyncCollection,
    n_semaphore: int = 128,
    batch_size: int = 100, # pictures
    batch_timeout: float = 0.5, # seconds
    on_batch_written: typing.Callable[[int], None] = None, # called with number of entries written
    on_finished: typing.Callable[[], None] = None,
) -> typing.Callable:

    r"""Drains `cache_queue` and writes batches to `cache_coll` via
    `insert_many`. Flushes when `batch_size` entries have accumulated or
    `batch_timeout` seconds have elapsed since the first entry in the current
    batch. Up to `n_semaphore` writes can be in-flight concurrently.
    Exits when `cache_queue` yields `None`."""

    sem = asyncio.Semaphore(n_semaphore)

    if on_batch_written is None:
        async def _flush(batch: list[dict]):
            async with sem:
                await cache_coll.insert_many(batch)
    else:
        async def _flush(batch: list[dict]):
            async with sem:
                await cache_coll.insert_many(batch)
            on_batch_written(len(batch))

    async def cache_writer():
        pending = set()
        batch = []
        try:
            while True:
                if len(batch) == 0: # start new batch with new `deadline`
                    entry = await cache_queue.get()
                    if entry is None: # exit condition
                        break
                    batch.append(entry)
                    deadline = loop.time() + batch_timeout
                else: # `batch` contains items, will be written when `deadline` or `batch_size` is reached
                    remaining = max(0.0, deadline - loop.time())
                    try:
                        entry = await asyncio.wait_for(cache_queue.get(), timeout=remaining)
                    except asyncio.TimeoutError: # write `batch`
                        task = asyncio.create_task(_flush(batch))
                        pending.add(task)
                        task.add_done_callback(pending.discard)
                        batch = []
                    else: # `deadline` not reached yet
                        if entry is None: # exit condition
                            task = asyncio.create_task(_flush(batch))
                            pending.add(task)
                            task.add_done_callback(pending.discard)
                            break
                        batch.append(entry)
                        if len(batch) >= batch_size: # write `batch`
                            task = asyncio.create_task(_flush(batch))
                            pending.add(task)
                            task.add_done_callback(pending.discard)
                            batch = []
            await asyncio.gather(*pending)
        finally:
            if on_finished is not None:
                on_finished()

    return cache_writer
