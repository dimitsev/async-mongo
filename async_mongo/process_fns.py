import typing
import pickle
import re
import time


def visualize_nested_dict(
    d: dict,
    cb: typing.Callable = lambda k, v, indent: print(indent*" " + f"{k} : {type(v)}"), # callback function to handle each dict item
    skip_keys: list = [], # list of dict keys to skip
    max_depth: int = -1, # number of nested levels to enter, -1 means infinite
    indent: int = 0, # irrelevant to you, don't touch
) -> None:
    r"""Visualizes contents of a nested dict, e.g. of a document loaded from a MongoDB collection."""
    for k, v in d.items():
        if k in skip_keys:
            continue
        cb(k, v, indent)
        if isinstance(v, dict) and max_depth != 0:
            visualize_nested_dict(d=v, cb=cb, skip_keys=skip_keys, max_depth=max_depth-1, indent=indent+4)


def flatten_dict(d: dict, sep: str=".") -> dict:
    r"""Converts {"key1": {"key2": {"key3": value123, ...}, ...}, ...}
    to {"key1.key2.key3": value123, ...}.
    Runtime is independent of the sizes and types of the values because
    these dictionary operations act only on pointers to the actual objects.
    A typical document including all keys and including ORCA pictures
    took 0.33 ms on an office PC."""
    r = {}
    for k, v in d.items():
        if isinstance(v, dict):
            for k2, v2 in flatten_dict(v).items():
                r[f"{k}{sep}{k2}"] = v2
        else:
            r[k] = v
    return r


def nest_dict(d: dict, sep: str=".") -> dict:
    r"""Converts {"key1.key2.key3": value123, ...}
    to {"key1": {"key2": {"key3": value123, ...}, ...}, ...}.
    Runtime is independent of the sizes and types of the values because
    these dictionary operations act only on pointers to the actual objects.
    A typical document including all keys and including ORCA pictures
    took 0.31 ms on an office PC."""
    r = {}
    for k, v in d.items():
        parts = k.split(sep)
        node = r
        for part in parts[:-1]:
            if part not in node:
                node[part] = {}
            node = node[part]
        node[parts[-1]] = v
    return r


def unpickle(doc: dict) -> dict:
    r"""Unpickles objects of type `bytes` at all nesting levels of `doc`.
    `pickle.loads()` frees python's GIL."""
    for k, v in doc.items():
        if isinstance(v, bytes):
            doc[k] = pickle.loads(v)
        elif isinstance(v, dict):
            doc[k] = unpickle(v)
    return doc


def get_process_fn(
    extract_fn = None, # per-picture extractor object: .matches(key), __call__(doc, pic_key) -> dict, .code_hash, .kwargs_hash
    toss_keys: list[str] = [], # these keys are deleted; accepts regex
    keep_keys: list[str] = [], # **only** these keys are kept; accepts regex; **overrides** `toss_keys`!
    record_processing_time: bool = False,
    cache_sink: typing.Callable[[dict], None] = None, # thread-safe callable that accepts a cache entry dict; None disables cache writes
) -> typing.Callable:

    if len(keep_keys) > 0:
        keep_pattern = re.compile("|".join(f"(?:{r})" for r in keep_keys))

        def keep(key: str) -> bool:
            return bool(keep_pattern.match(key))

    elif len(toss_keys) > 0:
        toss_pattern = re.compile("|".join(f"(?:{r})" for r in toss_keys))

        def keep(key: str) -> bool:
            return not bool(toss_pattern.match(key))

    else:
        def keep(key: str) -> bool:
            return True

    has_extract = extract_fn is not None and hasattr(extract_fn, "matches")
    if has_extract:
        code_hash = extract_fn.code_hash
        kwargs_hash = extract_fn.kwargs_hash

    def _process(doc: dict) -> dict:

        if record_processing_time:
            t0 = time.time()

        doc = flatten_dict(doc)
        doc = unpickle(doc)

        pictures_id = doc.pop("_pictures_id", None)

        if has_extract:
            pic_keys = [k for k in list(doc.keys()) if extract_fn.matches(k)]
            for pic_key in pic_keys:
                try:
                    extracted = extract_fn(doc, pic_key)
                except Exception as e:
                    doc.setdefault("extract_errors", {})[pic_key] = repr(e)
                    continue
                if cache_sink is not None and pictures_id is not None:
                    cache_sink({
                        "pictures_id": pictures_id,
                        "picture_key": pic_key.removeprefix("pictures."),
                        "extract_code_hash": code_hash,
                        "extract_kwargs_hash": kwargs_hash,
                        "extracted": extracted,
                    })

        doc = {k: v for k, v in doc.items() if keep(k)}

        if record_processing_time:
            doc["processing_time"] = time.time() - t0

        return doc

    return _process
