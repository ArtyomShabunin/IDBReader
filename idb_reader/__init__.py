"""
idb-reader - библиотека для чтения IDB архивов SPPA-3000T
"""

from .reader import IDBReader
from .models import SigMap
from .archive import IDBArchiveReader

__version__ = "0.1.0"
__all__ = ["IDBReader", "IDBArchiveReader", "SigMap"]
