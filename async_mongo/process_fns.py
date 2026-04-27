import typing
import pickle
import re
import time

from .extract_fns.tweezers import rois_pattern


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
    extract_fn: typing.Callable, # closure `(doc, pic_key) -> (doc, extracted)` with a `.matches(key)` attribute
    opt, # reads `toss_keys`, `keep_keys`, `keep_pictures` and `record_processing_time` off `opt`
    cache_sink: typing.Callable = None,
) -> typing.Callable:

    rois_pattern_compiled = re.compile(rois_pattern)
    rois_match = rois_pattern_compiled.fullmatch

    toss_pattern = re.compile("|".join(f"(?:{r})" for r in opt.toss_keys))
    keep_pattern = re.compile("|".join(f"(?:{r})" for r in opt.keep_keys))

    if len(opt.toss_keys) > 0 and len(opt.keep_keys) > 0:
        def keep(key: str) -> bool:
            return keep_pattern.search(key) and not toss_pattern.search(key)
    elif len(opt.toss_keys) > 0:
        def keep(key: str) -> bool:
            return not toss_pattern.search(key)
    elif len(opt.keep_keys) > 0:
        def keep(key: str) -> bool:
            return keep_pattern.search(key)
    else:
        keep = True

    def process_fn(doc: dict) -> dict:

        if opt.record_processing_time:
            t0 = time.time()

        doc = flatten_dict(doc)
        doc = unpickle(doc)

        pictures_id = doc.pop("_pictures_id", None)

        pic_keys = {}
        for k in doc.keys():
            matches, match_kwargs = extract_fn.matches(k)
            if matches:
                pic_keys[k] = match_kwargs

        had_writes = False

        for pic_key, match_kwargs in pic_keys.items():
            
            extracted = extract_fn(doc[pic_key], pic_key, **match_kwargs)
            
            if cache_sink is not None and pictures_id is not None:
                cache_sink(pictures_id, pic_key, extracted)
                had_writes = True

            if opt.keep_roi_arrays:
                doc |= extracted
            else:
                for k, v in extracted.items():
                    if not rois_match(k):
                        doc[k] = v
            
            if opt.keep_pictures:
                doc[pic_key.removeprefix("pictures.")] = doc.pop(pic_key)
            else:
                del doc[pic_key]
        
        if cache_sink is not None:
            cache_sink.shot_done(had_writes)
        
        if callable(keep):
            doc = {k: v for k, v in doc.items() if keep(k)}

        if opt.record_processing_time:
            doc["processing_time"] = time.time() - t0

        return doc

    return process_fn
