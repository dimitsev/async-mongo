import typing
import asyncio
import datetime

import pymongo
import bson

from .encoding import mongo_encode_sync, mongo_decode_sync
from .options import Options
from .errors import CacheError


async def link_resolver_apply_cache(
    cache_coll: pymongo.asynchronous.collection.AsyncCollection,
    opt: Options,
    doc: dict, # raw document from exp. shot collection
    tweezer_pic_keys: list[str], # to be looked up in cache
) -> tuple[dict, list[str]]:

    if opt.cache_lookup_latest: # ignore "extract_hash", just get newest cache doc per pic

        cache_docs = await (await cache_coll.aggregate([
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
        ])).to_list()

        if len(cache_docs) != len(tweezer_pic_keys):
            raise CacheError("Cache entries missing, you need to pass `extract_fn_kwargs[\"rois\"]`.")

        if opt.extract_hash_0 is None:
            opt.extract_hash_0 = cache_docs[0]["extract_hash"]

        for c_doc in cache_docs:
            if c_doc["extract_hash"] != opt.extract_hash_0:
                raise CacheError("Cache entries have inhomogeneous \"extract_hash\", you need to pass `extract_fn_kwargs[\"rois\"]`.")
            doc |= mongo_decode_sync(c_doc["extracted"])

        return doc, []
    
    else: # match "extract_hash", should get 0 or 1 cache doc per pic

        async with cache_coll.find(
            filter = {
                "pictures_id": doc["pictures"],
                "picture_key": {"$in": tweezer_pic_keys},
                "extract_hash": opt.extract_hash,
            },
            projection = {"_id": False, "picture_key": True, "extracted": True},
        ) as cursor:
            cache_docs = await cursor.to_list()

        if len(cache_docs) > len(tweezer_pic_keys):
            raise CacheError(f"Too many cache docs: tweezer_pic_keys = {tweezer_pic_keys},\ncache_docs = {cache_docs}")
            # this would mean multiple writes of the same cache doc, i.e. a code bug or multiple machines loading and caching the same exp_num simultaneously

        cache_hits = []
        for c_doc in cache_docs:
            cache_hits.append(c_doc["picture_key"])
            doc |= mongo_decode_sync(c_doc["extracted"])
        
        cache_misses = [k for k in tweezer_pic_keys if k not in cache_hits]

        return doc, cache_misses


def get_cache_sink(
    cache_queue: asyncio.Queue,
    opt: Options, # reads `extract_hash` off `opt`
) -> typing.Callable:

    r"""Builds a thread-safe, fire-and-forget `cache_sink(pictures_id, pic_key,
    extracted)` that packages the cache doc and schedules it onto the event
    loop via `call_soon_threadsafe`. Consumer threads never block.
    The returned callable has a `shot_done(had_writes)` attribute that pushes
    a per-shot-document completion marker onto the same queue."""

    async def cache_sink(
        extracted: dict,
    ):
        pictures_id = extracted.pop("pictures_id")
        t = datetime.datetime.now(datetime.timezone.utc)
        
        docs = []
        for pic_key, extr in extracted.items():
            docs.append({
                "pictures_id": pictures_id,
                "picture_key": pic_key.removeprefix("pictures."),
                "extract_hash": opt.extract_hash,
                "date": t,
                "extracted": mongo_encode_sync(extr),
            })
        
        await cache_queue.put(docs)

    return cache_sink
