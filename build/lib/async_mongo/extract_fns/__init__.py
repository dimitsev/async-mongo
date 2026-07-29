from .dummy import get_extract_dummy
from .mot import get_extract_mot
from .tweezers import get_extract_tweezers
from .cache_lookup_latest import get_extract_cache_lookup_latest


EXTRACT_FN_FACTORIES = {
    "dummy": get_extract_dummy,
    "mot": get_extract_mot,
    "tweezers": get_extract_tweezers,
    "cache_lookup_latest": get_extract_cache_lookup_latest,
}
