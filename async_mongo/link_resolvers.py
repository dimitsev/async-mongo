import typing
import asyncio
import re
import contextlib

import pymongo.asynchronous.mongo_client
# import gridfs
# import bson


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
    
    raise TypeError(f"link_resolver must be 'dummy', a callable, or a type, got {type(link_resolver)}")


def get_link_resolver(
    self,
    ### PROJECTION-RELATED ARGUMENTS ###
    tweezer_pic_camera: typing.Literal["all", "bottom", "top"] = "all", # **only** pictures from these cameras leave the Mongo server
    tweezer_pic_exclude: dict[str, list[int]] = {"bottom": [], "top": []}, # these pictures never leave the Mongo server
    tweezer_pic_include: dict[str, list[int]] = {"bottom": [], "top": []}, # **only** these pictures leave the Mongo server (default does not filter)
    # (You can give numbers that don't exist in the database; they have no effect.)
    ### CACHE-RELATED ARGUMENTS ###
    use_cache: bool = False,
    extract_code_hash: str = "",
    extract_kwargs_hash: str = "",
) -> type:
    
    tweezer_pic_pattern = re.compile(r"^tweezer_pic_(?P<index>\d+)_(?P<camera>\w+)$")
    tweezer_pic_camera = {cam: (tweezer_pic_camera in ["all", cam]) for cam in ["bottom", "top"]}
    tweezer_pic_excl_filtering = any([len(l) > 0 for l in tweezer_pic_exclude.values()])
    tweezer_pic_incl_filtering = any([len(l) > 0 for l in tweezer_pic_include.values()])
    
    class LinkResolver:
        
        def __init__(
            self,
            mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient, # is handled externally; no need to close
            database: str,
            doc_collection: str,
            cache_collection: str,
        ):
            # instantiate mongo objects here; no need to clean them up
            self.pictures_coll = mongo[database][doc_collection]
            self.cache_coll = mongo[database][cache_collection]
            # self.agridfs = gridfs.AsyncGridFS(mongo[database])
        
        
        async def __aenter__(self):
            return self # open other connections here
        
        
        async def __aexit__(self, exc_type, exc_val, exc_tb):
            pass # close active connections here; mongo is closed externally
        
        
        async def __call__(self, doc: dict) -> dict:
            # resolve links inside `doc`, such as ObjectIds

            tweezer_pic_keys, other_pic_keys = self.manage_picture_keys(doc["picture_keys"])

            # preserve the pictures ObjectId for cache writers downstream
            doc["_pictures_id"] = doc["pictures"]

            if use_cache and len(tweezer_pic_keys) > 0:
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
                tweezer_pic_match = tweezer_pic_pattern.match(k)
                
                if bool(tweezer_pic_match):
                    idx, cam = tweezer_pic_match.group("index", "camera")
                    if tweezer_pic_excl_filtering:
                        if int(idx) in tweezer_pic_exclude[cam]:
                            continue
                    if tweezer_pic_incl_filtering:
                        if int(idx) not in tweezer_pic_include[cam]:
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
            
            cache_docs = await self.cache_coll.find(
                filter = {
                    "pictures_id": doc["_pictures_id"],
                    "picture_key": {"$in": tweezer_pic_keys},
                    "extract_code_hash": extract_code_hash,
                    "extract_kwargs_hash": extract_kwargs_hash,
                },
                projection = {"_id": False, "picture_key": True, "extracted": True},
            ).to_list()

            assert len(cache_docs) <= len(tweezer_pic_keys), f"tweezer_pic_keys = {tweezer_pic_keys},\ncache_docs = {cache_docs}"

            cache_hits = []
            for c_doc in cache_docs:
                cache_hits.append(c_doc["picture_key"])
                for k, v in c_doc["extracted"].items():
                    doc[k] = v
            
            cache_misses = [k for k in tweezer_pic_keys if k not in cache_hits]
            
            return doc, cache_misses
    
    return LinkResolver
