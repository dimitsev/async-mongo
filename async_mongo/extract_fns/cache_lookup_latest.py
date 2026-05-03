import typing

from .tweezers import tweezer_pic_match


def get_extract_cache_lookup_latest(*args, **kwargs) -> typing.Callable:

    def matches(key: str) -> tuple[bool, dict]:
        return bool(tweezer_pic_match(key)), {}

    def extract_fn(doc: dict, pic_key: str):
        raise RuntimeError("This should never happen.")

    extract_fn.matches = matches

    return extract_fn
