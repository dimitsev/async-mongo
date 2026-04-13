from .mot import get_extract_roi
from .tweezers import get_extract_tweezers
from .dummy import get_extract_dummy

EXTRACT_FN_FACTORIES = {
    "roi": get_extract_roi,
    "tweezers": get_extract_tweezers,
    "dummy": get_extract_dummy,
}
