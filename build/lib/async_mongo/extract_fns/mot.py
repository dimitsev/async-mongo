import typing
import re

import numpy as np


mot_pic_pattern = r"pictures\.mot_pic"
bkg_pic_pattern = r"pictures\.background_pic"


def get_extract_mot(
    imaging_type: typing.Literal["absorption", "fluorescence"],
    x0: int = 0,
    y0: int = 0,
    w: int = -1,
    h: int = -1,
    keep_pictures: bool = True,
) -> typing.Callable:
    
    r"""Returns a per-picture extractor `(doc, pic_key) -> extracted_dict`.
    The returned callable carries a `.matches(key)` helper for `process_fn`
    to iterate over pic keys without knowing the regex."""

    if imaging_type == "absorption":
        def fn(img1, img2):
            return -np.log(img1/img2)
    elif imaging_type == "fluorescence":
        def fn(img1, img2):
            return img1-img2
    else:
        raise ValueError(f"unknown imaging_type: {imaging_type}")

    mot_pic_match = re.compile(mot_pic_pattern).fullmatch

    def matches(key: str) -> tuple[bool, dict]:
        return bool(mot_pic_match(key)), {}

    def extract_fn(doc: dict, pic_key: str) -> tuple[dict, dict]:

        r"""Requires `match(pic_key)[0] == True`."""

        mot = doc[pic_key].astype(np.float64)
        bkg = doc["pictures.background_pic"].astype(np.float64)

        analyzed = fn(mot, bkg)
        mot_image = analyzed[y0:y0+h, x0:x0+w]
        counts = float(np.sum(mot_image))

        return {
            "mot_image": mot_image,
            "mot_counts": counts,
        }

    extract_fn.matches = matches

    return extract_fn
