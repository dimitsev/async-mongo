import datetime
import pickle
import typing

import bson
import gridfs.asynchronous.grid_file
import numpy as np


_BSON_NATIVE = (
    type(None), bool, int, float, str, bytes,
    datetime.datetime, bson.ObjectId, bson.Decimal128,
)

_INLINE_LIMIT = 3*(1024**2)  # bytes; larger leaves spill to GridFS (if available)
_GRIDFS_MARKER = "__gridfs__"  # sole key of a dict that wraps a GridFS ObjectId


def mongo_encode_sync(obj):
    r"""Sync encoder, no GridFS. Big leaves are pickled inline regardless
    of size; if the resulting document exceeds Mongo's 16 MB limit,
    `insert_many` will raise at write time. Safe to call from worker
    threads where no event loop is available."""

    if isinstance(obj, _BSON_NATIVE):
        return obj
    if isinstance(obj, np.generic):  # numpy scalar: int64, float32, bool_, ...
        return obj.item()
    if isinstance(obj, dict):
        return {k: mongo_encode_sync(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [mongo_encode_sync(v) for v in obj]
    return bson.Binary(pickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL))


async def mongo_encode(
    obj,
    agridfs: gridfs.asynchronous.grid_file.AsyncGridFS = None,
):
    r"""Recursively convert `obj` into a BSON-insertable form. Preserves
    dict/list structure so Mongo can still filter on keys.
    - BSON-native types pass through untouched.
    - numpy scalars are unwrapped to Python scalars via `.item()`.
    - anything else (numpy arrays, custom objects) is pickled into a
      `bson.Binary` leaf.
    - if `agridfs` is given, pickle blobs larger than `_INLINE_LIMIT`
      bytes are uploaded to GridFS; the ObjectId is wrapped in a
      `{_GRIDFS_MARKER: oid}` dict so `mongo_decode` can distinguish it
      from an incidental ObjectId field.
    If `agridfs` is None this is a thin async wrapper around `mongo_encode_sync`."""

    if agridfs is None:
        return mongo_encode_sync(obj)

    if isinstance(obj, _BSON_NATIVE):
        return obj
    if isinstance(obj, np.generic):
        return obj.item()
    if isinstance(obj, dict):
        return {k: await mongo_encode(v, agridfs) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [await mongo_encode(v, agridfs) for v in obj]
    blob = pickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL)
    if len(blob) > _INLINE_LIMIT:
        return {_GRIDFS_MARKER: await agridfs.put(blob)}
    return bson.Binary(blob)


def mongo_decode_sync(obj):
    r"""Sync decoder, no GridFS. `bson.Binary` leaves are unpickled in
    place; encountering a `{_GRIDFS_MARKER: oid}` dict raises, since
    fetching GridFS contents requires an event loop (use the async
    `mongo_decode` in that case)."""

    if isinstance(obj, dict):
        if set(obj) == {_GRIDFS_MARKER}:
            raise ValueError(
                f"Document contains a GridFS reference ({_GRIDFS_MARKER!r}); "
                f"use async `mongo_decode` with an `agridfs` handle instead."
            )
        return {k: mongo_decode_sync(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [mongo_decode_sync(v) for v in obj]
    if isinstance(obj, bson.Binary):
        return pickle.loads(obj)
    return obj


async def mongo_decode(
    obj,
    agridfs: gridfs.asynchronous.grid_file.AsyncGridFS = None,
):
    r"""Inverse of `mongo_encode`. Reconstructs the original Python
    objects from a Mongo document. `bson.Binary` leaves are unpickled
    in place; `{_GRIDFS_MARKER: oid}` dicts are fetched from GridFS and
    unpickled (requires `agridfs`). All other BSON-native types pass
    through untouched.
    If `agridfs` is None this is a thin async wrapper around `mongo_decode_sync`."""

    if agridfs is None:
        return mongo_decode_sync(obj)

    if isinstance(obj, dict):
        if set(obj) == {_GRIDFS_MARKER}:
            async with await agridfs.get(obj[_GRIDFS_MARKER]) as f:
                return pickle.loads(await f.read())
        return {k: await mongo_decode(v, agridfs) for k, v in obj.items()}
    if isinstance(obj, list):
        return [await mongo_decode(v, agridfs) for v in obj]
    if isinstance(obj, bson.Binary):
        return pickle.loads(obj)
    return obj
