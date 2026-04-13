import typing
import re

import numpy as np
import numba
import skimage


def get_extract_roi(
    x0: int = 0,
    y0: int = 0,
    w: int = -1,
    h: int = -1,
    imaging_type: str = "absorption",
    keep_pictures: bool = False,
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
    
    mot_pic_pattern = re.compile(r"^pictures\.mot_pic$")

    def matches(key: str) -> bool:
        return bool(mot_pic_pattern.match(key))

    def extract_fn(doc: dict, pic_key: str) -> dict:
        mot = doc[pic_key].astype(np.float64)
        bkg = doc["pictures.background_pic"].astype(np.float64)

        analyzed = fn(mot, bkg)
        roi_image = analyzed[y0:y0+h, x0:x0+w]
        counts = float(np.sum(roi_image))

        doc["pictures.roi_image"] = roi_image
        doc["roi_counts"] = counts

        if not keep_pictures:
            del doc[pic_key]
            doc.pop("pictures.background_pic", None)

        return {"pictures.roi_image": roi_image, "roi_counts": counts}

    extract_fn.matches = matches
    return extract_fn


@numba.jit("float64[:,:,:](float64[:,:], int64[:,:])", nopython=True, nogil=True, cache=True)
def roi_cutouts(
    image: np.ndarray,
    rois: np.ndarray,
) -> np.ndarray:
    n = rois.shape[0]
    x0, x1, y0, y1 = rois[0]
    h = y1 - y0
    w = x1 - x0
    out = np.empty((n, h, w), dtype=np.float64)
    for i in range(n):
        x0, x1, y0, y1 = rois[i]
        for y in range(y0, y1):
            for x in range(x0, x1):
                out[i, y-y0, x-x0] = image[y, x]
    return out


@numba.jit("float64[:](float64[:,:], int64[:,:], float64)", nopython=True, nogil=True, cache=True)
def roi_sums(
    image: np.ndarray,
    rois: np.ndarray,
    background_value: np.float64 = 0.0,
) -> np.ndarray:
    n = rois.shape[0]
    out = np.empty(n, dtype=np.float64)
    for i in range(n):
        x0, x1, y0, y1 = rois[i]
        s = np.float64(0)
        for y in range(y0, y1):
            for x in range(x0, x1):
                s += image[y, x] - background_value
        out[i] = s
    return out


def get_extract_tweezers(
    rois: dict[str, np.ndarray], # format: {"bottom": [[x0, x1, y0, y1], ...], "top": [[x0, x1, y0, y1], ...]}
    keep_roi_arrays: bool = False, # example: "rois_1_bottom" is an np.ndarray with shape (n_rois, roi_height, roi_width)
    keep_pictures: bool = False,
    background_value: float|dict[str, float] = 200, # is subtracted from every pixel value, e.g. {"bottom": val0, "top": val1}
    background_image: dict[str, np.ndarray] = None, # is subtracted from every camera image, e.g. {"bottom": array0, "top": array1}
    deconvolve_psf: bool = False,
    psf: dict[str, np.ndarray] = None, # e.g. {"bottom": array0, "top": array1}
) -> typing.Callable:
    r"""Returns a per-picture extractor `(doc, pic_key) -> extracted_snapshot`.
    The returned callable carries a `.matches(key)` helper for `process_fn` to
    iterate over tweezer pic keys without knowing the regex."""

    rois = {k: v.astype(np.int64) for k, v in rois.items() if v is not None}

    if isinstance(background_value, dict):
        bkg_val = {k: np.float64(v) for k, v in background_value.items()}
    else:
        bkg_val = {k: np.float64(background_value) for k in rois.keys()}

    if background_image is not None:
        bkg_img = {k: img.astype(np.float64) for k, img in background_image.items()}
    else:
        bkg_img = {}

    add_key_funcs = {}
    for cam, rois_arr in rois.items():

        if keep_roi_arrays:
            x0, x1, y0, y1 = rois_arr.T
            h = y1 - y0
            w = x1 - x0

            if h.min() == h.max() and w.min() == w.max(): # ROI dimensions are homogeneous
                def _add_keys(doc: dict, image: np.ndarray, suffix: str, _r=rois_arr, _b=bkg_val[cam]) -> dict:
                    v = roi_cutouts(image, _r) - _b
                    doc["rois"+suffix] = v
                    doc["sums"+suffix] = v.sum(axis=(1,2))
                    return doc

            else: # ROI dimensions are inhomogeneous
                def _add_keys(doc: dict, image: np.ndarray, suffix: str, _r=rois_arr, _b=bkg_val[cam]) -> dict:
                    doc["rois"+suffix] = [image[y0:y1,x0:x1] - _b for x0, x1, y0, y1 in _r]
                    doc["sums"+suffix] = roi_sums(image, _r, _b)
                    return doc

        else:
            def _add_keys(doc: dict, image: np.ndarray, suffix: str, _r=rois_arr, _b=bkg_val[cam]) -> dict:
                doc["sums"+suffix] = roi_sums(image, _r, _b)
                return doc

        add_key_funcs[cam] = _add_keys
    
    tweezer_pic_pattern = re.compile(r"^pictures\.tweezer_pic(?P<suffix>_\d+_(?P<camera>\w+))$")

    def matches(key: str) -> bool:
        m = tweezer_pic_pattern.match(key)
        return bool(m) and m.group("camera") in add_key_funcs

    def extract_fn(doc: dict, pic_key: str) -> dict:
        m = tweezer_pic_pattern.match(pic_key)
        suffix, cam = m.group("suffix", "camera")

        image = doc[pic_key].astype(np.float64)

        if cam in bkg_img:
            image = image - bkg_img[cam]

        if deconvolve_psf:
            image = skimage.restoration.richardson_lucy(image, psf[cam], num_iter=10, clip=False)

        if image.dtype != np.float64:
            image = image.astype(np.float64)

        pre_keys = set(doc.keys())
        add_key_funcs[cam](doc, image, suffix)
        new_keys = set(doc.keys()) - pre_keys
        extracted = {k: doc[k] for k in new_keys}

        if keep_pictures:
            doc[pic_key.removeprefix("pictures.")] = doc.pop(pic_key)
        else:
            del doc[pic_key]

        return extracted

    extract_fn.matches = matches
    return extract_fn
