import typing


def get_extract_dummy(**kwargs) -> typing.Callable:
    def extract_fn(doc: dict, pic_key: str) -> dict:
        return {}

    extract_fn.matches = lambda key: False
    return extract_fn
