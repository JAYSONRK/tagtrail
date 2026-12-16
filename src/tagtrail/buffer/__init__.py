"""A small disk-backed message queue for store-and-forward.

This package is self-contained: it uses only the Python standard library and imports
nothing else from tagtrail, so it can be reused by other tools or moved out later.
"""

from .queue import (
    AddResult,
    DiskQueue,
    DiskQueueError,
    FullPolicy,
    KindLimit,
    Message,
)

__all__ = ["AddResult", "DiskQueue", "DiskQueueError", "FullPolicy", "KindLimit", "Message"]
