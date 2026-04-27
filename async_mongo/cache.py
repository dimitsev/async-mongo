import typing
import asyncio
import datetime

import pymongo
import bson

from .encoding import mongo_encode_sync
from .options import Options
from .extract_fns.tweezers import tweezer_pic_match


class CacheError(Exception):
    pass


def get_extract_CacheError(*args, **kwargs) -> typing.Callable:

    def matches(key: str) -> tuple[bool, dict]:
        return bool(tweezer_pic_match(key)), {}

    def extract_fn(doc: dict, pic_key: str):
        raise CacheError("A doc-key matched, even though `LinkResolver.apply_cache` should have already raised. You need to check the code logic for bugs!")

    extract_fn.matches = matches

    return extract_fn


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
    opt: Options, # reads `extract_hash` off `opt`
) -> typing.Callable:

    r"""Builds a thread-safe, fire-and-forget `cache_sink(pictures_id, pic_key,
    extracted)` that packages the cache doc and schedules it onto the event
    loop via `call_soon_threadsafe`. Consumer threads never block.
    The returned callable has a `shot_done(had_writes)` attribute that pushes
    a per-shot-document completion marker onto the same queue."""

    def cache_sink(
        pictures_id: bson.objectid.ObjectId,
        pic_key: str,
        extracted: dict,
    ) -> None:
    
        doc = {
            "pictures_id": pictures_id,
            "picture_key": pic_key.removeprefix("pictures."),
            "extract_hash": opt.extract_hash,
            "date": datetime.datetime.now(datetime.timezone.utc),
            "extracted": mongo_encode_sync(extracted),
        }
        loop.call_soon_threadsafe(cache_queue.put_nowait, doc)

    def shot_done(had_writes: bool) -> None:
        loop.call_soon_threadsafe(cache_queue.put_nowait, _ShotCompleted(had_writes))

    cache_sink.shot_done = shot_done

    return cache_sink


async def link_resolver_apply_cache(
    cache_coll: pymongo.asynchronous.collection.AsyncCollection,
    opt: Options,
    doc: dict, # raw document from exp. shot collection
    tweezer_pic_keys: list[str], # to be looked up in cache
) -> tuple[dict, list[str]]:

    if opt.cache_lookup_latest: # ignore "extract_hash", just get newest cache doc per pic

        cache_docs = await cache_coll.aggregate([
            {"$match": {
                "pictures_id": doc["pictures"],
                "picture_key": {"$in": tweezer_pic_keys},
            }},
            {"$sort": {"date": -1}}, # newest first
            {"$group": {
                "_id": "$picture_key",
                "extracted": {"$first": "$extracted"},
                "extract_hash": {"$first": "$extract_hash"},
            }},
            {"$unset": "_id"}, # drop groupby-id field
        ]).to_list()

        if len(cache_docs) != len(tweezer_pic_keys):
            raise CacheError("Cache entries missing, you need to pass `extract_fn_kwargs[\"rois\"]`.")
        
        doc["extract_hash"] = cache_docs[0]["extract_hash"]

        for c_doc in cache_docs:
            if c_doc["extract_hash"] != doc["extract_hash"]:
                raise CacheError("Cache entries have inhomogeneous \"extract_hash\", you need to pass `extract_fn_kwargs[\"rois\"]`.")
            doc |= mongo_decode_sync(c_doc["extracted"])

        return doc, []
    
    else: # match "extract_hash", should get 0 or 1 cache doc per pic

        cache_docs = await cache_coll.find(
            filter = {
                "pictures_id": doc["pictures"],
                "picture_key": {"$in": tweezer_pic_keys},
                "extract_hash": opt.extract_hash,
            },
            projection = {"_id": False, "picture_key": True, "extracted": True},
        ).to_list()

        if len(cache_docs) > len(tweezer_pic_keys):
            raise CacheError(f"Too many cache docs: tweezer_pic_keys = {tweezer_pic_keys},\ncache_docs = {cache_docs}")
            # this would mean multiple writes of the same cache doc, i.e. a code bug

        cache_hits = []
        for c_doc in cache_docs:
            cache_hits.append(c_doc["picture_key"])
            doc |= mongo_decode_sync(c_doc["extracted"])
        
        cache_misses = [k for k in tweezer_pic_keys if k not in cache_hits]

        return doc, cache_misses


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

    async def _mongo_flush_and_tqdm_update(batch: list[dict], shot_writes: list[bool]):
        if batch:
            async with sem:
                await cache_coll.insert_many(batch)
        if shot_writes:
            on_batch_done(shot_writes)

    async def cache_writer():
        batch = [] # each entry is the cache doc of a single image
        shot_writes = [] # each entry is `had_writes` of a single exp. shot
        async with asyncio.TaskGroup() as tg:

            def flush_update_reset(batch: list[dict], shot_writes: list[bool]):
                tg.create_task(_mongo_flush_and_tqdm_update(batch, shot_writes))
                return [], []

            while True:

                if batch:
                    try:
                        doc = await asyncio.wait_for(cache_queue.get(), timeout=max(0.0, deadline-loop.time()))
                    except asyncio.TimeoutError:
                        batch, shot_writes = flush_update_reset(batch, shot_writes)
                        continue
                else:
                    doc = await cache_queue.get()

                if doc is None:
                    batch, shot_writes = flush_update_reset(batch, shot_writes)
                    break
                
                if isinstance(doc, _ShotCompleted):
                    shot_writes.append(doc.had_writes)
                    continue

                was_empty = not batch
                batch.append(doc)
                if was_empty:
                    deadline = loop.time() + opt.cache_writer_batch_timeout
                
                if len(batch) >= opt.cache_writer_batch_size:
                    batch, shot_writes = flush_update_reset(batch, shot_writes)

    return cache_writer


def assert_homogeneous_extract_hash(docs: list[dict]) -> None:
    hashes = {d.get("extract_hash") for d in docs}
    if len(hashes) > 1:
        raise CacheError("Exp. shots have inhomogeneous \"extract_hash\", you need to pass `extract_fn_kwargs[\"rois\"]`.")
