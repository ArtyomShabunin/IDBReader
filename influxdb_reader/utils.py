"""
Вспомогательные функции для чтения данных InfluxDB
"""

import struct
import tarfile
import tempfile
import os
from pathlib import Path
from typing import List, Optional


def read_u32_le(b: bytes, offset: int) -> int:
    """Читает беззнаковое 32-битное целое число в формате little-endian"""
    return struct.unpack_from("<I", b, offset)[0]


def read_u64_le(b: bytes, offset: int) -> int:
    """Читает беззнаковое 64-битное целое число в формате little-endian"""
    return struct.unpack_from("<Q", b, offset)[0]


def read_i64_le(b: bytes, offset: int) -> int:
    """Читает знаковое 64-битное целое число в формате little-endian"""
    return struct.unpack_from("<q", b, offset)[0]


def read_f64_le(b: bytes, offset: int) -> float:
    """Читает 64-битное число с плавающей точкой в формате little-endian"""
    return struct.unpack_from("<d", b, offset)[0]


def extract_tar_archive(tar_path: str, extract_to: Optional[str] = None) -> str:
    """
    Распаковывает tar архив и возвращает путь к директории с распакованными файлами
    
    Args:
        tar_path: Путь к tar архиву
        extract_to: Директория для распаковки (если None, создается временная)
    
    Returns:
        Путь к директории с распакованными файлами
    """
    if extract_to is None:
        extract_to = tempfile.mkdtemp(prefix="influxdb_")
    else:
        os.makedirs(extract_to, exist_ok=True)
    
    with tarfile.open(tar_path, 'r') as tar:
        tar.extractall(extract_to)
    
    return extract_to


def find_tsm_files(directory: str) -> List[str]:
    """
    Находит все TSM файлы в директории рекурсивно
    
    Args:
        directory: Путь к директории
    
    Returns:
        Список путей к TSM файлам
    """
    tsm_files = []
    for root, dirs, files in os.walk(directory):
        for file in files:
            if file.endswith('.tsm'):
                tsm_files.append(os.path.join(root, file))
    return sorted(tsm_files)
