import typing
import re
import functools

import numpy as np
import numba
import skimage


class RoiError(IndexError):
    pass


tweezer_pic_pattern = r"tweezer_pic(?P<suffix>_(?P<index>\d+)_(?P<camera>\w+))"
rois_pattern = r"rois(?P<suffix>_(?P<index>\d+)_(?P<camera>\w+))"
sums_pattern = r"sums(?P<suffix>_(?P<index>\d+)_(?P<camera>\w+))"

tweezer_pic_match = re.compile(tweezer_pic_pattern).fullmatch
rois_match = re.compile(rois_pattern).fullmatch
sums_match = re.compile(sums_pattern).fullmatch


@numba.jit("float64[:](float64[:,:], int64[:,:], float64)", nopython=True, nogil=True, cache=True, boundscheck=True)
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


@numba.jit("float64[:,:,:](float64[:,:], int64[:,:])", nopython=True, nogil=True, cache=True, boundscheck=True)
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


def _extract_roi_sums(
    image: np.ndarray,
    suffix: str,
    rois_arr: np.ndarray,
    bkg_val: int|float,
) -> dict:
    return {
        "sums"+suffix: roi_sums(image, rois_arr, bkg_val),
    }


def _extract_rois_homog(
    image: np.ndarray,
    suffix: str,
    rois_arr: np.ndarray,
    bkg_val: int|float,
) -> dict:
    v = roi_cutouts(image, rois_arr) - bkg_val
    return {
        "rois"+suffix: v,
        "sums"+suffix: v.sum(axis=(1,2)),
    }


def _extract_rois_inhomog(
    image: np.ndarray,
    suffix: str,
    rois_arr: np.ndarray,
    bkg_val: int|float,
) -> dict:
    return {
        "rois"+suffix: [image[y0:y1,x0:x1] - bkg_val for x0, x1, y0, y1 in rois_arr],
        "sums"+suffix: roi_sums(image, rois_arr, bkg_val),
    }


def get_extract_tweezers(
    rois: dict[str, np.ndarray], # format: {"bottom": [[x0, x1, y0, y1], ...], "top": [[x0, x1, y0, y1], ...]}
    keep_roi_arrays: bool = False,
    background_value: float|dict[str, float] = 200, # is subtracted from every pixel value, e.g. {"bottom": val0, "top": val1}
    background_image: dict[str, np.ndarray] = None, # is subtracted from every camera image, e.g. {"bottom": array0, "top": array1}
    deconvolve_psf: bool = False,
    psf: dict[str, np.ndarray] = None, # e.g. {"bottom": array0, "top": array1}
) -> typing.Callable:
    
    r"""Returns a per-picture extractor `(doc, pic_key) -> extracted_dict`.
    The returned callable carries a `.matches(key)` helper for `process_fn`
    to iterate over tweezer pic keys without knowing the regex."""

    rois = {k: v.astype(np.int64) for k, v in rois.items() if v is not None}

    if isinstance(background_value, dict):
        bkg_val = {k: np.float64(background_value[k]) for k in rois.keys()}
    else:
        bkg_val = {k: np.float64(background_value) for k in rois.keys()}

    if background_image is not None:
        bkg_img = {k: img.astype(np.float64) for k, img in background_image.items()}
    else:
        bkg_img = {}

    extract_fns = {}
    for cam in rois.keys():
        if keep_roi_arrays:
            x0, x1, y0, y1 = rois[cam].T
            h = y1 - y0
            w = x1 - x0
            if h.min() == h.max() and w.min() == w.max():
                fn = _extract_rois_homog
            else:
                fn = _extract_rois_inhomog
        else:
            fn = _extract_roi_sums
        extract_fns[cam] = functools.partial(fn, rois_arr=rois[cam], bkg_val=bkg_val[cam])

    def matches(key: str) -> tuple[bool, dict]:
        m = tweezer_pic_match(key)
        if m and m.group("camera") in extract_fns.keys():
            return True, m.groupdict()
        else:
            return False, {}

    def extract_fn(image: np.ndarray, pic_key: str, *, suffix: str, camera: str, **kwargs) -> dict:

        r"""Requires `match(pic_key)[0] == True`.
        Keyword arguments (after `*`) are supplied by `**match(pic_key)[1]`."""

        img = image.astype(np.float64)

        if camera in bkg_img:
            img -= bkg_img[camera]

        if deconvolve_psf:
            img = skimage.restoration.richardson_lucy(img, psf[camera], num_iter=10, clip=False)
            if img.dtype != np.float64:
                img = img.astype(np.float64)
        
        try:
            extracted = extract_fns[camera](img, suffix)
        except IndexError as e:
            img_msg = f"{pic_key} has shape (Y={img.shape[0]}, X={img.shape[1]}); "
            x0, x1, y0, y1 = rois[camera].T
            rois_msg = f"rois[\"{camera}\"] has ranges Y={y0.min()}...{y1.max()}; X={x0.min()}...{x1.max()}"
            raise RoiError(img_msg + rois_msg) from e

        return extracted

    extract_fn.matches = matches

    return extract_fn
