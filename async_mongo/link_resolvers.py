import pymongo.asynchronous.mongo_client
import gridfs
import bson


def get_link_resolver(
    # You can give numbers that don't exist in the database; they have no effect.
    orca_exclude: dict[str, list[int]] = {"bottom": [], "top": []}, # these pictures never leave the Mongo server
    orca_include: dict[str, list[int]] = {"bottom": [], "top": []}, # **only** these pictures leave the Mongo server; **overrides** `orca_exclude`!
    include_orca_doc_id: bool = False, # whether to load mongo's "_id" key together with the pictures
) -> type:
    
    r"""See how `LinkResolver` is used in `async_architecture.py`."""
    
    pic_projection = {"_id": include_orca_doc_id}
    
    # pymongo's `collection.find_one()` does not support projection by
    # regex pattern (e.g. r"tweezer_pic_\d+_bottom"), only by explicit
    # key names (e.g. "tweezer_pic_0_bottom" or "tweezer_pic_2_bottom").
    
    if len(orca_include["bottom"]) > 0 or len(orca_include["top"]) > 0:
        
        for i in orca_include["bottom"]:
            pic_projection[f"tweezer_pic_{i}_bottom"] = True # load only these keys
        for i in orca_include["top"]:
            pic_projection[f"tweezer_pic_{i}_top"] = True # load only these keys
    
    elif len(orca_exclude["bottom"]) > 0 or len(orca_exclude["top"]) > 0:
        
        for i in orca_exclude["bottom"]:
            pic_projection[f"tweezer_pic_{i}_bottom"] = False # do not load these keys (but load everything else)
        for i in orca_exclude["top"]:
            pic_projection[f"tweezer_pic_{i}_top"] = False # do not load these keys (but load everything else)
    
    class LinkResolver:
        
        def __init__(
            self,
            mongo: pymongo.asynchronous.mongo_client.AsyncMongoClient,
            database: str,
            collection: str,
        ):
            self.agridfs = gridfs.AsyncGridFS(mongo[database])
            self.pictures = mongo[database]["pictures"]
        
        async def __aenter__(self):
            return self
        
        async def __aexit__(self, exc_type, exc_val, exc_tb):
            pass # close active connections here; mongo is closed externally
        
        async def __call__(self, doc: dict) -> dict:
            
            r"""Loads `ObjectId`-references from MongoDB, e.g. camera pictures."""
            
            if isinstance(doc["pictures"], bson.objectid.ObjectId):
                doc["pictures"] = await self.pictures.find_one({"_id": doc["pictures"]}, projection=pic_projection)
            
            return doc ### comment out this line if you want to resolve the links below ###
            
            for d in [doc["parameters"]]:
                for k, v in d.items():
                    if k in ["_id", "_data_id"]:
                        continue
                    elif isinstance(v, bson.objectid.ObjectId):
                        async with (await self.agridfs.get(v)) as grid_out:
                            d[k] = await grid_out.read() # bytes
        
            for k, v in doc.items():
                if k in ["_id", "_data_id", "pictures", "parameters"]:
                    continue
                elif isinstance(v, bson.objectid.ObjectId):
                    async with (await self.agridfs.get(v)) as grid_out:
                        doc[k] = await grid_out.read() # bytes
            
            return doc

    return LinkResolver
