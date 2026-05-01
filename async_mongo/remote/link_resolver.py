import asyncio
import contextlib
import functools
import re
import typing

import pymongo
# import gridfs
# import bson

from .options import Options
from .extract_fns.tweezers import tweezer_pic_match
from .cache import link_resolver_apply_cache


def get_link_resolver(opt: Options) -> type:
    r"""Reads `tweezer_pic_camera`, `tweezer_pic_exclude`, `tweezer_pic_include`,
    `use_cache`, `cache_lookup_latest` and `extract_hash` off `opt`.

    When `cache_lookup_latest` is True, `apply_cache` ignores `extract_hash`
    and instead returns the latest-by-`date` cache entry per `picture_key`.
    In that mode, missing entries raise `KeyError` (no `extract_fn` fallback)
    and the latest `date` is attached to the doc as `_extraction_date`."""

    tweezer_pic_camera = {cam: (opt.tweezer_pic_camera in ["all", cam]) for cam in ["bottom", "top"]}
    tweezer_pic_excl_filtering = any(len(l) > 0 for l in opt.tweezer_pic_exclude.values())
    tweezer_pic_incl_filtering = any(len(l) > 0 for l in opt.tweezer_pic_include.values())

    class LinkResolver:

        def __init__(
            self,
            mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient, # is handled externally; no need to close
        ):
            # instantiate mongo objects here; no need to clean them up
            self.pictures_coll = mongo[opt.database][opt.pic_collection]
            self.cache_coll = mongo[opt.database][opt.cache_collection]
        
        
        async def __aenter__(self):
            return self # open other connections here
        
        
        async def __aexit__(self, exc_type, exc_val, exc_tb):
            pass # close active connections here; mongo is closed externally
        
        
        async def __call__(self, doc: dict) -> dict:
            # resolve links inside `doc`, such as ObjectIds

            tweezer_pic_keys = self.get_tweezer_pic_keys(doc["picture_keys"])

            if len(tweezer_pic_keys) > 0:
                doc, cache_misses = await self.apply_cache(doc=doc, tweezer_pic_keys=tweezer_pic_keys)
                fetch_keys = cache_misses + other_pic_keys
            else:
                fetch_keys = tweezer_pic_keys + other_pic_keys

            if fetch_keys:
                pic_doc = await self.pictures_coll.find_one(
                    filter = {"_id": doc["pictures"]},
                    projection = {"_id": False} | {k: True for k in fetch_keys},
                )
                doc |= pic_doc
            
            return doc
        
        
        def get_tweezer_pic_keys(self, picture_keys: list[str]) -> list[str]:

            r"""Needed for both camera pic filtering (LinkResolver's
            standard functionality) and for cache usage."""
            
            tweezer_pic_keys = []
            
            for k in picture_keys:
                
                if (m := tweezer_pic_match(k)):
                    idx, cam = m.group("index", "camera")
                    if tweezer_pic_excl_filtering:
                        if int(idx) in opt.tweezer_pic_exclude[cam]:
                            continue
                    if tweezer_pic_incl_filtering:
                        if int(idx) not in opt.tweezer_pic_include[cam]:
                            continue
                    if tweezer_pic_camera[cam]:
                        tweezer_pic_keys.append(k)
            
            return tweezer_pic_keys
        
        
        async def get_cache_misses(
            pictures_id: bson.objectid.ObjectId, # "pictures"-key from exp. shot collection
            tweezer_pic_keys: list[str], # to be looked up in cache
        ) -> list[str]:

            async with self.cache_coll.find(
                filter = {
                    "pictures_id": pictures_id,
                    "picture_key": {"$in": tweezer_pic_keys},
                    "extract_hash": opt.extract_hash,
                },
                projection = {"_id": False, "picture_key": True},
            ) as cursor:
                cache_docs = await cursor.to_list()

            cache_hits = [c_doc["picture_key"] for c_doc in cache_docs]
            cache_misses = [k for k in tweezer_pic_keys if k not in cache_hits]

            return cache_misses
    
    return LinkResolver
