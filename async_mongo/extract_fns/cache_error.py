import typing

from .tweezers import tweezer_pic_match
from ..cache import CacheError


def get_extract_CacheError(*args, **kwargs) -> typing.Callable:

    def matches(key: str) -> tuple[bool, dict]:
        return bool(tweezer_pic_match(key)), {}

    def extract_fn(doc: dict, pic_key: str):
        raise CacheError("A doc-key matched, even though `LinkResolver.apply_cache` should have already raised. You need to check the code logic for bugs!")

    extract_fn.matches = matches

    return extract_fn
