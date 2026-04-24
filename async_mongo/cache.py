import typing
import asyncio

import pymongo

from .encoding import mongo_encode_sync
from .options import Options


class _ShotCompleted:
    r"""Sentinel marker pushed onto `cache_queue` after a document's pic_keys
    have all been sunk. Lets `cache_writer` tick a per-document progress bar
    without counting pictures."""
    __slots__ = ("had_writes",)
    def __init__(self, had_writes: bool):
        self.had_writes = had_writes


def get_cache_sink(
    loop: asyncio.AbstractEventLoop,
    cache_queue: asyncio.Queue,
    opt: Options, # reads `extract_code_hash` and `extract_kwargs_hash` off `opt`
) -> typing.Callable:

    r"""Builds a thread-safe, fire-and-forget `cache_sink(pictures_id, pic_key,
    extracted)` that packages the cache doc and schedules it onto the event
    loop via `call_soon_threadsafe`. Consumer threads never block.
    The returned callable has a `shot_done(had_writes)` attribute that pushes
    a per-shot-document completion marker onto the same queue."""

    def cache_sink(pictures_id, pic_key: str, extracted: dict) -> None:
        doc = {
            "pictures_id": pictures_id,
            "picture_key": pic_key.removeprefix("pictures."),
            "extract_code_hash": opt.extract_code_hash,
            "extract_kwargs_hash": opt.extract_kwargs_hash,
            "extracted": mongo_encode_sync(extracted),
        }
        loop.call_soon_threadsafe(cache_queue.put_nowait, doc)

    def shot_done(had_writes: bool) -> None:
        loop.call_soon_threadsafe(cache_queue.put_nowait, _ShotCompleted(had_writes))

    cache_sink.shot_done = shot_done

    return cache_sink


def get_cache_writer(
    loop: asyncio.AbstractEventLoop,
    cache_queue: asyncio.Queue,
    cache_coll: pymongo.asynchronous.collection.AsyncCollection,
    opt: Options,
    on_batch_done: typing.Callable[[list[bool]], None],
) -> typing.Callable:

    r"""Drains `cache_queue` and writes batches to `cache_coll` via
    `insert_many`. Flushes when `batch_size` docs have accumulated or
    `batch_timeout` seconds have elapsed since the first doc in the
    current batch.

    After each flush, `on_batch_done` is called with the
    equivalent of `[shot_marker.had_writes for shot_marker in batch]`.
    Up to `opt.n_semaphore_cache_writer` batch writes can be in-flight
    concurrently.

    Runs inside an `asyncio.TaskGroup`: the first `insert_many` failure
    cancels the remaining flushes and is re-raised immediately, rather
    than being deferred until `cache_queue` has fully drained.
    
    Exits normally when `cache_queue` yields `None`.
    
    Note: Cache docs belonging to a single exp. shot may be distributed
    across batch boundaries. For these shots, `on_batch_done` may be
    called too early or too late. If an Exception occurs, the final count
    of the cache writer's tqdm progress bar will likely be inaccurate."""

    sem = asyncio.Semaphore(opt.n_semaphore_cache_writer)

    async def _mongo_flush_tqdm_update(batch: list[dict], had_writes: list[bool]):
        if batch:
            async with sem:
                await cache_coll.insert_many(batch)
        if had_writes:
            on_batch_done(had_writes)

    async def _tqdm_update(had_writes: bool, tasks: list[asyncio.Task]):
        await asyncio.gather(*tasks)
        on_batch_done([had_writes])

    async def cache_writer():
        batch: list[dict] = [] # individual images' cache docs
        had_writes: list[bool] = [] # experimental shots' `had_writes`

        # management of `_ShotCompleted`-instances whose images are split across two batches
        just_flushed = False
        edge_armed = False # set to True if `just_flushed` and 
        old_flush_task = None
        edge_case = None
        
        async with asyncio.TaskGroup() as tg:

            def flush_and_reset():
                nonlocal batch, had_writes, just_flushed, edge_case, old_flush_task

                new_flush_task = tg.create_task(_mongo_flush_tqdm_update(batch, had_writes))
                batch = []
                had_writes = []

                if edge_case is not None:
                    tg.create_task(_tqdm_update(edge_case, [old_flush_task, new_flush_task]))
                    edge_case = None
                
                just_flushed = True
                old_flush_task = new_flush_task
            
            while True:
                
                if batch:
                    try:
                        doc = await asyncio.wait_for(cache_queue.get(), timeout=max(0.0, deadline-loop.time()))
                    except asyncio.TimeoutError:
                        flush_and_reset()
                        continue
                else:
                    doc = await cache_queue.get()

                if doc is None:
                    flush_and_reset()
                    break
                
                if isinstance(doc, _ShotCompleted):
                    if edge_armed:
                        edge_case = doc.had_writes
                        edge_armed = False
                    else:
                        had_writes.append(doc.had_writes)
                else: # image doc destined for cache collection
                    if not batch:
                        deadline = loop.time() + opt.cache_writer_batch_timeout
                    batch.append(doc)
                    if just_flushed:
                        edge_armed = True
                
                just_flushed = False
                
                if len(batch) >= opt.cache_writer_batch_size:
                    flush_and_reset()

    return cache_writer
