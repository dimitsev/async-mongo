import typing
import asyncio
import hashlib
import inspect

import numpy as np


CACHE_BATCH_SIZE = 100
CACHE_BATCH_TIMEOUT = 0.5 # seconds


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
    r"""Central hash computation used by `find_and_process` to tag cache
    entries. `code_hash` is derived from the Python source of the factory
    function itself (i.e. the `def get_extract_...` body, including all
    branches) so any edit to the extraction logic busts the cache. `kwargs_hash`
    is derived from a canonicalized repr of the kwargs passed to the factory."""
    # Hash the entire source file so that edits to module-level helpers
    # (e.g. roi_cutouts, roi_sums) also bust the cache.
    source_file = inspect.getfile(extract_fn_factory)
    with open(source_file, "rb") as f:
        source = f.read()
    code_hash = hashlib.sha256(source).hexdigest()[:16]
    blob = _canonicalize_for_hash(extract_fn_kwargs)
    kwargs_hash = hashlib.sha256(blob).hexdigest()[:16]
    return code_hash, kwargs_hash


def make_cache_sink(
    loop: asyncio.AbstractEventLoop,
    cache_queue: asyncio.Queue,
    extract_code_hash: str,
    extract_kwargs_hash: str,
) -> typing.Callable:
    r"""Builds a thread-safe, fire-and-forget `cache_sink(pictures_id, pic_key,
    extracted)` that packages the cache entry and schedules it onto the event
    loop via `call_soon_threadsafe`. Consumer threads never block on the queue
    or on the mongo write."""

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


async def cache_writer(
    cache_queue: asyncio.Queue,
    cache_coll,
    batch_size: int = CACHE_BATCH_SIZE,
    batch_timeout: float = CACHE_BATCH_TIMEOUT,
) -> None:
    r"""Drains `cache_queue` and writes batches to `cache_coll` via
    `insert_many`. Flushes when `batch_size` entries have accumulated or
    `batch_timeout` seconds have elapsed since the first entry in the current
    batch. Exits when the queue yields `None`."""
    loop = asyncio.get_running_loop()
    batch = []
    deadline = None
    while True:
        if not batch:
            entry = await cache_queue.get()
            if entry is None:
                break
            batch.append(entry)
            deadline = loop.time() + batch_timeout
        else:
            remaining = max(0.0, deadline - loop.time())
            try:
                entry = await asyncio.wait_for(cache_queue.get(), timeout=remaining)
            except asyncio.TimeoutError:
                await cache_coll.insert_many(batch)
                batch = []
                deadline = None
                continue
            if entry is None: # exit condition
                await cache_coll.insert_many(batch)
                batch = []
                break
            batch.append(entry)
            if len(batch) >= batch_size:
                await cache_coll.insert_many(batch)
                batch = []
                deadline = None
    if batch:
        await cache_coll.insert_many(batch)
