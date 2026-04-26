import typing


def get_extract_dummy(*args, **kwargs) -> typing.Callable:

    def matches(key: str) -> tuple[bool, dict]:
        return False, {}

    def extract_fn(doc: dict, pic_key: str) -> tuple[dict, dict]:
        return doc, {}

    extract_fn.matches = matches

    return extract_fn
