import typing
import re

import numpy as np


def get_extract_roi(
    imaging_type: typing.Literal["absorption", "fluorescence"],
    x0: int = 0,
    y0: int = 0,
    w: int = -1,
    h: int = -1,
    keep_pictures: bool = True,
) -> typing.Callable:
    
    r"""Returns a per-picture extractor `(doc, pic_key) -> extracted_snapshot`.
    The returned callable carries a `.matches(key)` helper for `process_fn` to
    iterate over pic keys without knowing the regex."""

    if imaging_type == "absorption":
        def fn(img1, img2):
            return -np.log(img1/img2)
    elif imaging_type == "fluorescence":
        def fn(img1, img2):
            return img1-img2
    else:
        raise ValueError(f"unknown imaging_type: {imaging_type}")

    mot_pic_pattern = re.compile(r"pictures\.mot_pic")

    def matches(key: str) -> tuple[bool, dict]:
        return bool(mot_pic_pattern.fullmatch(key)), {}

    def extract_fn(doc: dict, pic_key: str) -> tuple[dict, dict]:

        r"""Requires `match(pic_key)[0] == True`."""

        mot = doc[pic_key].astype(np.float64)
        bkg = doc["pictures.background_pic"].astype(np.float64)

        analyzed = fn(mot, bkg)
        roi_image = analyzed[y0:y0+h, x0:x0+w]
        counts = float(np.sum(roi_image))

        extracted = {
            "pictures.roi_image": roi_image,
            "roi_counts": counts,
        }

        if not keep_pictures:
            del doc[pic_key]
            del doc["pictures.background_pic"]

        return doc|extracted, extracted

    extract_fn.matches = matches

    return extract_fn
