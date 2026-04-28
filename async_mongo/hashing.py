import typing
import hashlib
import inspect

import numpy as np


def _canonicalize_for_hash(obj) -> bytes:

    r"""Serialize arbitrary kwargs into bytes that are identical for value-equal
    inputs. Numpy arrays are serialized as (shape, dtype, bytes) so that two
    arrays with the same shape, dtype and contents hash identically regardless
    of memory layout.

    Numeric scalars (Python `int`/`float`/`bool`, numpy integer/floating/bool)
    are normalized to `float` so e.g. `200`, `200.0`, `np.int32(200)` and
    `True`/`1`/`1.0` collapse to the same bytes. Numeric arrays (int, uint,
    bool, float dtypes) are cast to `float64` for the same reason. Complex,
    object, and string arrays are left as-is."""

    if isinstance(obj, np.ndarray):
        if obj.dtype.kind in ("i", "u", "b", "f"):
            obj = obj.astype(np.float64)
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

    if isinstance(obj, (bool, int, float, np.integer, np.floating, np.bool_)):
        return b"num|" + repr(float(obj)).encode()

    return repr(obj).encode()


def compute_extract_hash(
    extract_fn_factory: typing.Callable,
    extract_fn_kwargs: dict,
) -> str:

    r"""Central hash computation used to tag cache entries. Combines the
    Python source file of `extract_fn_factory` (so any edit to its file
    busts the cache) and a canonicalized repr of `extract_fn_kwargs`
    (which are passed to `extract_fn_factory`) into a single hash. Keeping
    this as one combined hash keeps the cache collection's index small.

    Default-valued parameters of `extract_fn_factory` that the caller
    omitted are filled in before canonicalization, so omitting a kwarg
    hashes identically to explicitly passing its default."""

    source_file = inspect.getfile(extract_fn_factory)
    with open(source_file, "rb") as f:
        source_blob = f.read()

    default_kwargs = {
        name: param.default
        for name, param in inspect.signature(extract_fn_factory).parameters.items()
        if param.default is not inspect.Parameter.empty
    }

    kwargs_blob = _canonicalize_for_hash(default_kwargs|extract_fn_kwargs)

    return hashlib.sha256(source_blob + b"|" + kwargs_blob).hexdigest()[:16]
