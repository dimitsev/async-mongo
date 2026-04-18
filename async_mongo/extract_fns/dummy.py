import typing


def get_extract_dummy(*args, **kwargs) -> typing.Callable:

    def extract_fn(doc: dict, *_args, **_kwargs) -> tuple[dict, dict]:
        return doc, {}

    extract_fn.matches = lambda key: False

    return extract_fn
