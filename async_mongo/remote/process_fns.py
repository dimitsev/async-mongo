import typing
import re
import time


def get_process_fn(
    extract_fn: typing.Callable, # closure `(doc, pic_key) -> (doc, extracted)` with a `.matches(key)` attribute
    opt, # reads `toss_keys`, `keep_keys`, `keep_pictures` and `record_processing_time` off `opt`
) -> typing.Callable:

    def process_fn(doc: dict) -> tuple[dict, dict]:

        doc = unpickle(doc)

        pic_keys = {}
        for k in doc.keys():
            matches, match_kwargs = extract_fn.matches(k)
            if matches:
                pic_keys[k] = match_kwargs
        
        extracted = {"pictures_id": doc.pop("pictures")}
        
        for pic_key, match_kwargs in pic_keys.items():
            
            if opt.do_cache_writes:
                ex = extract_fn(doc[pic_key], pic_key, **match_kwargs)
                extracted[pic_key] = ex
            else:
                doc |= extract_fn(doc[pic_key], pic_key, **match_kwargs)
            
            if not opt.keep_pictures:
                del doc[pic_key]

        return extracted

    return process_fn
