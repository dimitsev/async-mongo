import typing
import re
import time

from .options import LoadingOptions


def get_process_fn(
    extract_fn: typing.Callable, # closure `(doc, pic_key) -> (doc, extracted)` with a `.matches(key)` attribute
    opt_load: LoadingOptions, # reads `toss_keys`, `keep_keys`, `keep_pictures` and `record_processing_time` off `opt_load`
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
