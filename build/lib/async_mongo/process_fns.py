import pickle
import re
import time
import typing

from .options import LoadingOptions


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


def dict_diff(d1, d2, path=""):
    diffs = []

    keys = set(d1.keys()) | set(d2.keys())

    for key in keys:
        new_path = f"{path}.{key}" if path else str(key)

        if key not in d1:
            diffs.append(f"+ {new_path}: {d2[key]!r}")
        elif key not in d2:
            diffs.append(f"- {new_path}: {d1[key]!r}")
        else:
            v1, v2 = d1[key], d2[key]
            
            if isinstance(v1, dict) and isinstance(v2, dict):
                diffs.extend(dict_diff(v1, v2, new_path))
            elif v1 != v2:
                diffs.append(f"~ {new_path}: {v1!r} -> {v2!r}")

    return diffs


def unpickle(doc: dict) -> dict:
    r"""Unpickles objects of type `bytes` at all nesting levels of `doc`.
    `pickle.loads()` frees python's GIL."""
    for k, v in doc.items():
        if isinstance(v, bytes):
            doc[k] = pickle.loads(v)
        elif isinstance(v, dict):
            doc[k] = unpickle(v)
    return doc


def get_process_fn_local(
    extract_fn: typing.Callable,
    opt_load: LoadingOptions,
) -> typing.Callable:

    toss_pattern = re.compile("|".join(f"(?:{r})" for r in opt_load.toss_keys))
    keep_pattern = re.compile("|".join(f"(?:{r})" for r in opt_load.keep_keys))

    if len(opt_load.toss_keys) > 0 and len(opt_load.keep_keys) > 0:
        def keep(key: str) -> bool:
            return keep_pattern.search(key) and not toss_pattern.search(key)
    elif len(opt_load.toss_keys) > 0:
        def keep(key: str) -> bool:
            return not toss_pattern.search(key)
    elif len(opt_load.keep_keys) > 0:
        def keep(key: str) -> bool:
            return keep_pattern.search(key)
    else:
        keep = True

    do_filtering = callable(keep)

    def process_fn(doc: dict) -> tuple[dict, dict]:

        if opt_load.record_processing_time:
            t0 = time.time()

        doc = flatten_dict(doc)
        doc = unpickle(doc)

        pic_keys = {}
        for k in doc.keys():
            matches, match_kwargs = extract_fn.matches(k)
            if matches:
                pic_keys[k] = match_kwargs
        
        extracted = {"pictures_id": doc.pop("pictures")}
        
        for pic_key, match_kwargs in pic_keys.items():
            
            if opt_load.do_cache_writes:
                ex = extract_fn(doc[pic_key], pic_key, **match_kwargs)
                extracted[pic_key] = ex
                doc |= ex
            else:
                doc |= extract_fn(doc[pic_key], pic_key, **match_kwargs)
            
            if not opt_load.keep_pictures:
                del doc[pic_key]
        
        if do_filtering:
            doc = {k: v for k, v in doc.items() if keep(k)}

        if opt_load.record_processing_time:
            doc["processing_time"] = time.time() - t0

        return doc, extracted

    return process_fn


def get_process_fn_server(extract_fn: typing.Callable) -> typing.Callable:

    def process_fn(doc: dict) -> tuple[dict, dict]:
        doc = unpickle(doc)

        pic_keys = {}
        for k in doc.keys():
            matches, match_kwargs = extract_fn.matches(k)
            if matches:
                pic_keys[k] = match_kwargs
        
        extracted = {"pictures_id": doc.pop("pictures")}
        for pic_key, match_kwargs in pic_keys.items():
            extracted[pic_key] = extract_fn(doc[pic_key], pic_key, **match_kwargs)
        
        return extracted

    return process_fn
