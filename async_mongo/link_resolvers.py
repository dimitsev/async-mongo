import typing
import asyncio
import re
import contextlib

import pymongo
# import gridfs
# import bson

from .encoding import mongo_decode_sync
from .options import Options
from .extract_fns.tweezers import tweezer_pic_pattern
from .cache import CacheError


class LinkResolverDummy:

    def __init__(self, *args, **kwargs):
        pass # instantiate mongo objects here; no need to clean them up

    async def __aenter__(self):
        return self # open other connections here
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        pass # close active connections here; mongo is closed externally

    async def __call__(self, doc: dict) -> dict:
        return doc # resolve links inside `doc`, such as ObjectIds


def normalize_link_resolver(
    link_resolver: typing.Literal["dummy"] | typing.Callable | type,
) -> type:
    
    if isinstance(link_resolver, type):
        return link_resolver
    
    if link_resolver == "dummy":
        return LinkResolverDummy
    
    if callable(link_resolver):

        @contextlib.asynccontextmanager
        async def factory(*args, **kwargs):
            async def resolve(doc: dict) -> dict:
                result = link_resolver(doc)
                if asyncio.iscoroutine(result):
                    return await result
                else:
                    return result
            yield resolve
        
        return factory


def get_link_resolver(opt: Options) -> type:
    r"""Reads `tweezer_pic_camera`, `tweezer_pic_exclude`, `tweezer_pic_include`,
    `use_cache`, `cache_lookup_latest` and `extract_hash` off `opt`.

    When `cache_lookup_latest` is True, `apply_cache` ignores `extract_hash`
    and instead returns the latest-by-`date` cache entry per `picture_key`.
    In that mode, missing entries raise `KeyError` (no `extract_fn` fallback)
    and the latest `date` is attached to the doc as `_extraction_date`."""

    tweezer_pic_match = re.compile(tweezer_pic_pattern).fullmatch
    tweezer_pic_camera = {cam: (opt.tweezer_pic_camera in ["all", cam]) for cam in ["bottom", "top"]}
    tweezer_pic_excl_filtering = any(len(l) > 0 for l in opt.tweezer_pic_exclude.values())
    tweezer_pic_incl_filtering = any(len(l) > 0 for l in opt.tweezer_pic_include.values())

    cache_pipeline_date_mode = [
        # {"$match": ...}, # filter
        {"$sort": {"date": -1}}, # newest first
        {"$group": {
            "_id": "$picture_key",
            "extracted": {"$first": "$extracted"},
            "extract_hash": {"$first": "$extract_hash"},
        }},
        {"$unset": "_id"}, # drop groupby-id field
    ]

    class LinkResolver:

        def __init__(
            self,
            mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient, # is handled externally; no need to close
            opt,
        ):
            # instantiate mongo objects here; no need to clean them up
            self.pictures_coll = mongo[opt.database][opt.pic_collection]
            self.cache_coll = mongo[opt.database][opt.cache_collection]
            # self.agridfs = gridfs.AsyncGridFS(mongo[opt.database])
        
        
        async def __aenter__(self):
            return self # open other connections here
        
        
        async def __aexit__(self, exc_type, exc_val, exc_tb):
            pass # close active connections here; mongo is closed externally
        
        
        async def __call__(self, doc: dict) -> dict:
            # resolve links inside `doc`, such as ObjectIds

            tweezer_pic_keys, other_pic_keys = self.manage_picture_keys(doc["picture_keys"])

            # preserve the pictures ObjectId for cache writers downstream
            doc["_pictures_id"] = doc["pictures"]

            if opt.use_cache and len(tweezer_pic_keys) > 0:
                doc, cache_misses = await self.apply_cache(doc, tweezer_pic_keys)
                fetch_keys = cache_misses + other_pic_keys
            else:
                fetch_keys = tweezer_pic_keys + other_pic_keys

            if fetch_keys:
                doc["pictures"] = await self.pictures_coll.find_one(
                    filter = {"_id": doc["_pictures_id"]},
                    projection = {"_id": False} | {k: True for k in fetch_keys},
                )
            else:
                del doc["pictures"]
            
            # for d in [doc["parameters"]]:
            #     for k, v in d.items():
            #         if k in ["_id", "_data_id"]:
            #             continue
            #         elif isinstance(v, bson.objectid.ObjectId):
            #             async with (await self.agridfs.get(v)) as grid_out:
            #                 d[k] = await grid_out.read() # bytes
            
            # for k, v in doc.items():
            #     if k in ["_id", "_data_id", "pictures", "parameters"]:
            #         continue
            #     elif isinstance(v, bson.objectid.ObjectId):
            #         async with (await self.agridfs.get(v)) as grid_out:
            #             doc[k] = await grid_out.read() # bytes
            
            return doc
        
        
        def manage_picture_keys(
            self,
            picture_keys: list[str],
        ) -> tuple[list[str], list[str]]:
            
            tweezer_pic_keys = []
            other_pic_keys = []
            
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
                else:
                    other_pic_keys.append(k)
            
            return tweezer_pic_keys, other_pic_keys


        async def apply_cache(
            self,
            doc: dict,
            tweezer_pic_keys: list[str],
        ) -> tuple[dict, list[str]]:

            if opt.cache_lookup_latest: # ignore "extract_hash", just get newest cache doc per pic
                
                filt = {"$match": {
                    "pictures_id": doc["_pictures_id"],
                    "picture_key": {"$in": tweezer_pic_keys},
                }}
                cache_docs = await self.cache_coll.aggregate([filt]+cache_pipeline_date_mode).to_list()

                if len(cache_docs) != len(tweezer_pic_keys):
                    raise CacheError("Cache entries missing, you need to pass `extract_fn_kwargs[\"rois\"]`.")
                
                doc["extract_hash"] = cache_docs[0]["extract_hash"]

                for c_doc in cache_docs:
                    if doc["extract_hash"] != c_doc["extract_hash"]:
                        raise CacheError("Cache entries have inhomogeneous \"extract_hash\", you need to pass `extract_fn_kwargs[\"rois\"]`.")
                    extracted = mongo_decode_sync(c_doc["extracted"])
                    for k, v in extracted.items():
                        doc[k] = v

                return doc, []
            
            else: # match "extract_hash", should get 0 or 1 cache doc per pic

                cache_docs = await self.cache_coll.find(
                    filter = {
                        "pictures_id": doc["_pictures_id"],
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
                    extracted = mongo_decode_sync(c_doc["extracted"])
                    for k, v in extracted.items():
                        doc[k] = v
                
                cache_misses = [k for k in tweezer_pic_keys if k not in cache_hits]

                return doc, cache_misses
    
    return LinkResolver
