import typing
import asyncio

import pymongo

from .encoding import mongo_encode_sync
from .options import Options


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
    opt: Options, # reads `extract_code_hash` and `extract_kwargs_hash` off `opt`
) -> typing.Callable:

    r"""Builds a thread-safe, fire-and-forget `cache_sink(pictures_id, pic_key,
    extracted)` that packages the cache doc and schedules it onto the event
    loop via `call_soon_threadsafe`. Consumer threads never block.
    The returned callable has a `doc_done(had_writes)` attribute that pushes
    a per-document completion marker onto the same queue."""

    def cache_sink(pictures_id, pic_key: str, extracted: dict) -> None:
        doc = {
            "pictures_id": pictures_id,
            "picture_key": pic_key.removeprefix("pictures."),
            "extract_code_hash": opt.extract_code_hash,
            "extract_kwargs_hash": opt.extract_kwargs_hash,
            "extracted": mongo_encode_sync(extracted),
        }
        loop.call_soon_threadsafe(cache_queue.put_nowait, doc)

    def doc_done(had_writes: bool) -> None:
        loop.call_soon_threadsafe(cache_queue.put_nowait, _DocDone(had_writes))

    cache_sink.doc_done = doc_done

    return cache_sink


def get_cache_writer(
    loop: asyncio.AbstractEventLoop,
    cache_queue: asyncio.Queue,
    cache_coll: pymongo.asynchronous.collection.AsyncCollection,
    opt: Options,
    on_doc_done: typing.Callable[[bool], None], # called with `had_writes` once per document
) -> typing.Callable:

    r"""Drains `cache_queue` and writes batches to `cache_coll` via
    `insert_many`. Flushes when `batch_size` entries have accumulated or
    `batch_timeout` seconds have elapsed since the first entry in the
    current batch. Up to `opt.n_semaphore_cache_writer` writes can be
    in-flight concurrently. Exits when `cache_queue` yields `None`.

    `on_doc_done(had_writes)` is called once per document:
    - with `had_writes=False` (all pic_keys were cache hits): fires
      immediately on the `_DocDone` marker.
    - with `had_writes=True`: fires only after Mongo has ack'd
      `insert_many` for every batch that contained this document's cache
      entries. This makes the progress counter reflect committed writes
      rather than just queued ones.

    Runs inside an `asyncio.TaskGroup`: the first `insert_many` failure
    cancels the remaining flushes and is re-raised immediately, rather
    than being deferred until the queue has fully drained."""

    sem = asyncio.Semaphore(opt.n_semaphore_cache_writer)

    async def _flush(batch: list[dict]):
        async with sem:
            await cache_coll.insert_many(batch)

    async def cache_writer():
        batch = []
        inflight: set[asyncio.Task] = set()

        async with asyncio.TaskGroup() as tg:

            def schedule_flush(b: list[dict]):
                t = tg.create_task(_flush(b))
                inflight.add(t)
                t.add_done_callback(inflight.discard)

            async def tick_after(tasks: list[asyncio.Task]):
                if tasks:
                    await asyncio.gather(*tasks)
                on_doc_done(True)

            while True:
                if batch:
                    try:
                        entry = await asyncio.wait_for(
                            cache_queue.get(),
                            timeout=max(0.0, deadline-loop.time()),
                        )
                    except asyncio.TimeoutError:
                        schedule_flush(batch)
                        batch = []
                        continue
                else:
                    entry = await cache_queue.get()

                if entry is None:
                    if batch:
                        schedule_flush(batch)
                    break
                if isinstance(entry, _DocDone):
                    if entry.had_writes:
                        if batch:
                            schedule_flush(batch)
                            batch = []
                        tg.create_task(tick_after(list(inflight)))
                    else:
                        on_doc_done(False)
                    continue

                was_empty = not batch
                batch.append(entry)
                if was_empty:
                    deadline = loop.time() + opt.cache_writer_batch_timeout
                elif len(batch) >= opt.cache_writer_batch_size:
                    schedule_flush(batch)
                    batch = []

    return cache_writer
