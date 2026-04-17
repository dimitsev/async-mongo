"""Backward-compatible re-exports.

All functionality has moved to its respective subpackage:
- load_local  -> async_mongo.local.standalone
- load_remote -> async_mongo.remote.client
- serve, _cli -> async_mongo.remote.server
"""

from .local.standalone import load_local
from .remote.client import load_remote
from .remote.server import serve, _cli


if __name__ == "__main__":
    _cli()
