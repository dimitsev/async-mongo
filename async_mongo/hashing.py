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


def compute_extract_hashes(
    extract_fn_factory: typing.Callable,
    extract_fn_kwargs: dict,
) -> tuple[str, str]:

    r"""Central hash computation used to tag cache entries.
    `code_hash` is derived from the Python file of `extract_fn_factory`,
    so any edit to its file busts the cache.
    `kwargs_hash` is derived from a canonicalized repr of
    `extract_fn_kwargs`, which are passed to `extract_fn_factory`."""

    source_file = inspect.getfile(extract_fn_factory)
    with open(source_file, "rb") as f:
        source = f.read()
    code_hash = hashlib.sha256(source).hexdigest()[:16]

    blob = _canonicalize_for_hash(extract_fn_kwargs)
    kwargs_hash = hashlib.sha256(blob).hexdigest()[:16]

    return code_hash, kwargs_hash
