import typing
import re
import hashlib
import inspect

import numpy as np
import numba
import skimage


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


def _canonicalize_for_hash(obj) -> bytes:
    r"""Serialize kwargs into bytes that are identical for value-equal inputs.
    Numpy arrays need special handling so that two arrays with the same shape,
    dtype and contents hash the same regardless of memory layout."""
    if isinstance(obj, np.ndarray):
        return b"ndarray|" + repr(obj.shape).encode() + b"|" + obj.dtype.str.encode() + b"|" + obj.tobytes()
    if isinstance(obj, dict):
        parts = [b"dict|"]
        for k in sorted(obj.keys(), key=lambda x: repr(x)):
            parts.append(repr(k).encode())
            parts.append(b":")
            parts.append(_canonicalize_for_hash(obj[k]))
            parts.append(b";")
        return b"".join(parts)
    if isinstance(obj, (list, tuple)):
        return (b"list|" if isinstance(obj, list) else b"tuple|") + b",".join(_canonicalize_for_hash(x) for x in obj)
    return repr(obj).encode()


class ExtractROI:
    r"""Per-picture extractor for (mot_pic, background_pic) -> roi_image.
    `__call__(doc, pic_key)` is invoked once per doc; `pic_key` is the mot_pic
    key, and the background_pic is looked up from the same doc."""

    def __init__(
        self,
        x0: int = 0,
        y0: int = 0,
        w: int = -1,
        h: int = -1,
        imaging_type: str = "absorption",
    ):
        self.x0 = x0
        self.y0 = y0
        self.w = w
        self.h = h
        self.imaging_type = imaging_type

        if imaging_type == "absorption":
            def fn(img1, img2):
                return -np.log(img1/img2)
        elif imaging_type == "fluorescence":
            def fn(img1, img2):
                return img1-img2
        else:
            raise ValueError(f"unknown imaging_type: {imaging_type}")
        self._fn = fn

        self._pattern = re.compile(r"^pictures\.mot_pic$")

        sources = [
            inspect.getsource(type(self).__call__),
            inspect.getsource(self._fn),
        ]
        self.code_hash = hashlib.sha256("\n".join(sources).encode()).hexdigest()[:16]

        kwargs_blob = _canonicalize_for_hash({
            "x0": x0, "y0": y0, "w": w, "h": h, "imaging_type": imaging_type,
        })
        self.kwargs_hash = hashlib.sha256(kwargs_blob).hexdigest()[:16]

    def matches(self, key: str) -> bool:
        return bool(self._pattern.match(key))

    def __call__(self, doc: dict, pic_key: str) -> dict:
        extracted = {}
        mot = doc[pic_key].astype(np.float64)
        bkg = doc["pictures.background_pic"].astype(np.float64)

        analyzed = self._fn(mot, bkg)
        roi_image = analyzed[self.y0:self.y0+self.h, self.x0:self.x0+self.w]
        counts = float(np.sum(roi_image))

        doc["pictures.roi_image"] = roi_image
        doc["roi_counts"] = counts
        extracted["pictures.roi_image"] = roi_image
        extracted["roi_counts"] = counts
        return extracted


class ExtractTweezers:
    r"""Per-picture extractor for `pictures.tweezer_pic_<index>_<camera>` keys.
    `matches(key)` decides whether a given flat key is a tweezer picture this
    instance should process; `__call__(doc, pic_key)` runs the per-picture
    extraction and returns a snapshot of the newly-added {key: value} pairs."""

    _pattern = re.compile(r"^pictures\.tweezer_pic(?P<suffix>_\d+_(?P<camera>\w+))$")

    def __init__(
        self,
        rois: dict[str, np.ndarray], # format: {"bottom": [[x0, x1, y0, y1], ...], "top": [[x0, x1, y0, y1], ...]}
        keep_roi_arrays: bool = False, # example: "rois_1_bottom" is an np.ndarray with shape (n_rois, roi_height, roi_width)
        keep_pictures: bool = False,
        background_value: float|dict[str, float] = 200, # is subtracted from every pixel value, e.g. {"bottom": val0, "top": val1}
        background_image: dict[str, np.ndarray] = None, # is subtracted from every camera image, e.g. {"bottom": array0, "top": array1}
        deconvolve_psf: bool = False,
        psf: dict[str, np.ndarray] = None, # e.g. {"bottom": array0, "top": array1}
    ):
        self.keep_roi_arrays = keep_roi_arrays
        self.keep_pictures = keep_pictures
        self.deconvolve_psf = deconvolve_psf
        self.psf = psf

        rois = {k: v for k, v in rois.items() if v is not None}
        self.rois = {k: v.astype(np.int64) for k, v in rois.items()}

        if isinstance(background_value, dict):
            self.bkg_val = {k: np.float64(v) for k, v in background_value.items()}
        else:
            self.bkg_val = {k: np.float64(background_value) for k in self.rois.keys()}

        if background_image is not None:
            self.bkg_img = {k: img.astype(np.float64) for k, img in background_image.items()}
        else:
            self.bkg_img = {}

        # Resolve per-camera add-keys helpers up front so we can hash only the
        # selected variant and so `__call__` can dispatch without branching on
        # config each call.
        self._add_keys_funcs = {
            cam: self._build_add_keys(cam, self.rois[cam]) for cam in self.rois.keys()
        }

        sources = [inspect.getsource(type(self).__call__)]
        seen_helpers = set()
        for cam, helper in self._add_keys_funcs.items():
            name = helper.__qualname__
            if name not in seen_helpers:
                sources.append(inspect.getsource(helper))
                seen_helpers.add(name)
        sources.append(inspect.getsource(roi_cutouts.py_func))
        sources.append(inspect.getsource(roi_sums.py_func))
        self.code_hash = hashlib.sha256("\n".join(sources).encode()).hexdigest()[:16]

        kwargs_blob = _canonicalize_for_hash({
            "rois": rois,
            "keep_roi_arrays": keep_roi_arrays,
            "keep_pictures": keep_pictures,
            "background_value": background_value,
            "background_image": background_image,
            "deconvolve_psf": deconvolve_psf,
            "psf": psf,
        })
        self.kwargs_hash = hashlib.sha256(kwargs_blob).hexdigest()[:16]

    def _build_add_keys(self, cam: str, rois_arr: np.ndarray) -> typing.Callable:
        r"""Returns `(doc, image, suffix) -> doc` for the selected config.
        We branch here once so the hot path in `__call__` is flat."""
        bkg_val_cam = self.bkg_val[cam]

        if self.keep_roi_arrays:
            x0, x1, y0, y1 = rois_arr.T
            h = y1 - y0
            w = x1 - x0

            if h.min() == h.max() and w.min() == w.max():
                def add_keys_homogeneous(doc, image, suffix):
                    v = roi_cutouts(image, rois_arr) - bkg_val_cam
                    doc["rois"+suffix] = v
                    doc["sums"+suffix] = v.sum(axis=(1,2))
                    return doc
                return add_keys_homogeneous
            else:
                def add_keys_inhomogeneous(doc, image, suffix):
                    doc["rois"+suffix] = [image[y0:y1,x0:x1] - bkg_val_cam for x0, x1, y0, y1 in rois_arr]
                    doc["sums"+suffix] = roi_sums(image, rois_arr, bkg_val_cam)
                    return doc
                return add_keys_inhomogeneous

        else:
            def add_keys_sums_only(doc, image, suffix):
                doc["sums"+suffix] = roi_sums(image, rois_arr, bkg_val_cam)
                return doc
            return add_keys_sums_only

    def matches(self, key: str) -> bool:
        m = self._pattern.match(key)
        if not m:
            return False
        return m.group("camera") in self._add_keys_funcs

    def __call__(self, doc: dict, pic_key: str) -> dict:
        m = self._pattern.match(pic_key)
        suffix = m.group("suffix")
        cam = m.group("camera")

        image = doc[pic_key].astype(np.float64)

        if cam in self.bkg_img:
            image = image - self.bkg_img[cam]

        if self.deconvolve_psf:
            image = skimage.restoration.richardson_lucy(image, self.psf[cam], num_iter=10, clip=False)

        if image.dtype != np.float64:
            image = image.astype(np.float64)

        pre_keys = set(doc.keys())
        self._add_keys_funcs[cam](doc, image, suffix)
        new_keys = set(doc.keys()) - pre_keys
        extracted = {k: doc[k] for k in new_keys}

        if self.keep_pictures:
            stripped = pic_key.removeprefix("pictures.")
            doc[stripped] = doc.pop(pic_key)
        else:
            del doc[pic_key]

        return extracted


def extract_roi(
    x0: int = 0,
    y0: int = 0,
    w: int = -1,
    h: int = -1,
    imaging_type: str = "absorption",
) -> ExtractROI:
    return ExtractROI(x0=x0, y0=y0, w=w, h=h, imaging_type=imaging_type)


def extract_tweezers(
    rois: dict[str, np.ndarray],
    keep_roi_arrays: bool = False,
    keep_pictures: bool = False,
    background_value: float|dict[str, float] = 200,
    background_image: dict[str, np.ndarray] = None,
    deconvolve_psf: bool = False,
    psf: dict[str, np.ndarray] = None,
) -> ExtractTweezers:
    return ExtractTweezers(
        rois=rois,
        keep_roi_arrays=keep_roi_arrays,
        keep_pictures=keep_pictures,
        background_value=background_value,
        background_image=background_image,
        deconvolve_psf=deconvolve_psf,
        psf=psf,
    )
