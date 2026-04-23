import typing
import re
import functools

import numpy as np
import numba
import skimage


class RoiError(IndexError):
    pass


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


def _add_keys_homog(
    doc: dict,
    image: np.ndarray,
    suffix: str,
    rois_arr: np.ndarray,
    bkg_val: int|float,
) -> tuple[dict, dict]:
    v = roi_cutouts(image, rois_arr) - bkg_val
    extracted = {
        "rois"+suffix: v,
        "sums"+suffix: v.sum(axis=(1,2)),
    }
    return doc|extracted, extracted


def _add_keys_inhomog(
    doc: dict,
    image: np.ndarray,
    suffix: str,
    rois_arr: np.ndarray,
    bkg_val: int|float,
) -> tuple[dict, dict]:
    extracted = {
        "rois"+suffix: [image[y0:y1,x0:x1] - bkg_val for x0, x1, y0, y1 in rois_arr],
        "sums"+suffix: roi_sums(image, rois_arr, bkg_val),
    }
    return doc|extracted, extracted


def _add_keys_sums_only(
    doc: dict,
    image: np.ndarray,
    suffix: str,
    rois_arr: np.ndarray,
    bkg_val: int|float,
) -> tuple[dict, dict]:
    extracted = {
        "sums"+suffix: roi_sums(image, rois_arr, bkg_val),
    }
    return doc|extracted, extracted


def get_extract_tweezers(
    rois: dict[str, np.ndarray], # format: {"bottom": [[x0, x1, y0, y1], ...], "top": [[x0, x1, y0, y1], ...]}
    keep_roi_arrays: bool = False, # example: "rois_1_bottom" is an np.ndarray with shape (n_rois, roi_height, roi_width)
    keep_pictures: bool = False,
    background_value: float|dict[str, float] = 200, # is subtracted from every pixel value, e.g. {"bottom": val0, "top": val1}
    background_image: dict[str, np.ndarray] = None, # is subtracted from every camera image, e.g. {"bottom": array0, "top": array1}
    deconvolve_psf: bool = False,
    psf: dict[str, np.ndarray] = None, # e.g. {"bottom": array0, "top": array1}
) -> typing.Callable:
    
    r"""Returns a per-picture extractor `(doc, pic_key) -> (doc, extracted)`.
    `doc` is what reaches the user; `extracted` is the subset of newly added
    keys, used for cache writes. The returned callable carries a
    `.matches(key)` helper for `process_fn` to iterate over tweezer pic keys
    without knowing the regex."""

    rois = {k: v.astype(np.int64) for k, v in rois.items() if v is not None}

    if isinstance(background_value, dict):
        bkg_val = {k: np.float64(background_value[k]) for k in rois.keys()}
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
            if h.min() == h.max() and w.min() == w.max():
                fn = _add_keys_homog
            else:
                fn = _add_keys_inhomog
        else:
            fn = _add_keys_sums_only
        add_key_funcs[cam] = functools.partial(fn, rois_arr=rois_arr, bkg_val=bkg_val[cam])

    tweezer_pic_pattern = re.compile(r"pictures\.tweezer_pic(?P<suffix>_\d+_(?P<camera>\w+))")

    def matches(key: str) -> tuple[bool, dict]:
        m = tweezer_pic_pattern.fullmatch(key)
        if bool(m) and m.group("camera") in add_key_funcs.keys():
            return True, m.groupdict()
        else:
            return False, {}

    def extract_fn(doc: dict, pic_key: str, *, suffix: str, camera: str) -> tuple[dict, dict]:

        r"""Requires `match(pic_key)[0] == True`.
        Keyword arguments (after `*`) are supplied by `**match(pic_key)[1]`."""

        image = doc[pic_key].astype(np.float64)

        if camera in bkg_img:
            image = image - bkg_img[camera]

        if deconvolve_psf:
            image = skimage.restoration.richardson_lucy(image, psf[camera], num_iter=10, clip=False)

        if image.dtype != np.float64:
            image = image.astype(np.float64)
        
        try:
            doc, extracted = add_key_funcs[camera](doc, image, suffix)
        except IndexError as e:
            img_msg = f"{pic_key} has shape (Y={image.shape[0]}, X={image.shape[1]}); "
            x0, x1, y0, y1 = rois[camera].T
            rois_msg = f"rois[\"{camera}\"] has ranges Y={y0.min()}...{y1.max()}; X={x0.min()}...{x1.max()}"
            raise RoiError(img_msg + rois_msg) from e

        if keep_pictures:
            doc[pic_key.removeprefix("pictures.")] = doc.pop(pic_key)
        else:
            del doc[pic_key]

        return doc, extracted

    extract_fn.matches = matches

    return extract_fn
