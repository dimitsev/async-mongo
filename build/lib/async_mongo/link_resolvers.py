import asyncio
import contextlib
import functools
import typing

import pymongo
# import gridfs
# import bson

from .options import LoadingOptions
from .extract_fns.tweezers import tweezer_pic_match
from .cache import link_resolver_apply_cache_local, link_resolver_apply_cache_server


class LinkResolverDummy:

    def __init__(self, *args, **kwargs):
        pass # instantiate mongo objects here; no need to clean them up

    async def __aenter__(self):
        return self # open other connections here
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        pass # close active connections here; mongo is closed externally

    async def resolve_local(self, doc: dict) -> dict:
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


def get_link_resolver(opt_load: LoadingOptions) -> type:
    r"""Reads `tweezer_pic_camera`, `tweezer_pic_exclude`, `tweezer_pic_include`,
    `use_cache`, `cache_lookup_latest` and `extract_hash` off `opt_load`.

    When `cache_lookup_latest` is True, `apply_cache` ignores `extract_hash`
    and instead returns the latest-by-`date` cache entry per `picture_key`.
    In that mode, missing entries raise `KeyError` (no `extract_fn` fallback)
    and the latest `date` is attached to the doc as `_extraction_date`."""

    tweezer_pic_camera = {cam: (opt_load.tweezer_pic_camera in ["all", cam]) for cam in ["bottom", "top"]}
    tweezer_pic_excl_filtering = any(len(l) > 0 for l in opt_load.tweezer_pic_exclude.values())
    tweezer_pic_incl_filtering = any(len(l) > 0 for l in opt_load.tweezer_pic_include.values())

    class LinkResolver:

        def __init__(
            self,
            mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient, # is handled externally; no need to close
            opt_load,
        ):
            # instantiate mongo objects here; no need to clean them up
            self.pictures_coll = mongo[opt_load.database][opt_load.pic_collection]
            self.cache_coll = mongo[opt_load.database][opt_load.cache_collection]
            # self.agridfs = gridfs.AsyncGridFS(mongo[opt_load.database])

            self.apply_cache_local = functools.partial(
                link_resolver_apply_cache_local,
                cache_coll = self.cache_coll,
                opt_load = opt_load,
            )

            self.apply_cache_server = functools.partial(
                link_resolver_apply_cache_server,
                cache_coll = self.cache_coll,
                opt_load = opt_load,
            )
        
        
        async def __aenter__(self):
            return self # open other connections here
        
        
        async def __aexit__(self, exc_type, exc_val, exc_tb):
            pass # close active connections here; mongo is closed externally
        
        
        async def resolve_local(self, doc: dict) -> dict:

            tweezer_pic_keys, other_pic_keys = self.filter_picture_keys(doc["picture_keys"])

            if opt_load.use_cache and len(tweezer_pic_keys) > 0:
                doc, cache_misses = await self.apply_cache_local(
                    doc = doc,
                    tweezer_pic_keys = tweezer_pic_keys,
                )
                fetch_keys = cache_misses + other_pic_keys
            else:
                fetch_keys = tweezer_pic_keys + other_pic_keys

            if fetch_keys:
                pic_doc = await self.pictures_coll.find_one(
                    filter = {"_id": doc["pictures"]},
                    projection = {"_id": False} | {k: True for k in fetch_keys},
                )
                doc |= pic_doc
            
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
        
        
        async def resolve_server(self, doc: dict) -> dict:

            tweezer_pic_keys = self.filter_picture_keys(doc["picture_keys"])[0]

            cache_misses = []
            if len(tweezer_pic_keys) > 0:
                cache_misses = await self.apply_cache_server(
                    pictures_id = doc["pictures"],
                    tweezer_pic_keys = tweezer_pic_keys,
                )

            if cache_misses:
                pic_doc = await self.pictures_coll.find_one(
                    filter = {"_id": doc["pictures"]},
                    projection = {"_id": False} | {k: True for k in cache_misses},
                )
                doc |= pic_doc
            
            return doc
        
        
        def filter_picture_keys(self, picture_keys: list[str]) -> tuple[list[str], list[str]]:

            r"""Needed for both camera pic filtering (LinkResolver's
            standard functionality) and for cache usage."""
            
            tweezer_pic_keys = []
            other_pic_keys = []
            
            for k in picture_keys:
                
                if (m := tweezer_pic_match(k)):
                    idx, cam = m.group("index", "camera")
                    if not tweezer_pic_camera[cam]:
                        continue
                    if tweezer_pic_excl_filtering:
                        if int(idx) in opt_load.tweezer_pic_exclude[cam]:
                            continue
                    if tweezer_pic_incl_filtering:
                        if int(idx) not in opt_load.tweezer_pic_include[cam]:
                            continue
                    tweezer_pic_keys.append(k)
                else:
                    other_pic_keys.append(k)
            
            return tweezer_pic_keys, other_pic_keys
    
    return LinkResolver
