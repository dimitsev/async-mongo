import datetime
import bson
import pickle

import gridfs


async def _get_encoded(
    agridfs: gridfs.asynchronous.grid_file.AsyncGridFS,
    document,
):
    primitives = (bool, int, float, str, datetime.datetime)

    async def encode(obj):
        
        if isinstance(obj, list):
            obj = [(await encode(v)) for v in obj]
        elif isinstance(obj, dict):
            obj = {k: (await encode(v)) for k, v in obj.items()}
        
        # Convert numpy primitives to python primitives
        if hasattr(obj, "item") and obj.shape == ():
            obj = obj.item()
        
        # Everything that's not a primitive should be stored as binary data
        if not isinstance(obj, primitives):
            obj = bson.binary.Binary(pickle.dumps(obj, protocol=2))
        
        # Everything that's too big should be stored in gridfs
        if len(bson.BSON.encode({"_": obj})) > 3e6:
            obj = await agridfs.put(obj)

        return obj

    return (await encode(document))
