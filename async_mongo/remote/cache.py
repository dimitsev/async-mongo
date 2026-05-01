import datetime

import pymongo

from .encoding import mongo_encode_sync, mongo_decode_sync
from .options import Options
from .errors import CacheError


def generate_cache_docs(opt: Options, extracted: dict) -> list[dict]:

    pictures_id = extracted.pop("pictures_id")
    t = datetime.datetime.now(datetime.timezone.utc)
    
    return [{
        "pictures_id": pictures_id,
        "picture_key": pic_key.removeprefix("pictures."),
        "extract_hash": opt.extract_hash,
        "date": t,
        "extracted": mongo_encode_sync(extr),
    } for pic_key, extr in extracted.items()]
