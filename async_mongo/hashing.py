import typing
import hashlib
import inspect

import numpy as np


def _canonicalize_for_hash(obj) -> bytes:

    r"""Serialize arbitrary kwargs into bytes that are identical for value-equal
    inputs. Numpy arrays are serialized as (shape, dtype, bytes) so that two
    arrays with the same shape, dtype and contents hash identically regardless
    of memory layout."""

    if isinstance(obj, np.ndarray):
        return b"ndarray|" + repr(obj.shape).encode() + b"|" + obj.dtype.str.encode() + b"|" + obj.tobytes()

    if isinstance(obj, dict):
        parts = [b"dict|"]
        for k in sorted(obj.keys(), key=lambda x: repr(x)):
            parts.append(repr(k).encode())
            parts.append(b":")
            parts.append(_canonicalize_for_hash(obj[k]))
            parts.append(b";")
        return b"".join(parts)

    if isinstance(obj, (list, tuple)):
        head = b"list|" if isinstance(obj, list) else b"tuple|"
        return head + b",".join(_canonicalize_for_hash(x) for x in obj)

    return repr(obj).encode()


def compute_extract_hash(
    extract_fn_factory: typing.Callable,
    extract_fn_kwargs: dict,
) -> str:

    r"""Central hash computation used to tag cache entries. Combines the
    Python source file of `extract_fn_factory` (so any edit to its file
    busts the cache) and a canonicalized repr of `extract_fn_kwargs`
    (which are passed to `extract_fn_factory`) into a single hash. Keeping
    this as one combined hash keeps the cache collection's index small."""

    source_file = inspect.getfile(extract_fn_factory)
    with open(source_file, "rb") as f:
        source = f.read()

    blob = _canonicalize_for_hash(extract_fn_kwargs)

    h = hashlib.sha256()
    h.update(source)
    h.update(b"|")
    h.update(blob)
    return h.hexdigest()[:16]
