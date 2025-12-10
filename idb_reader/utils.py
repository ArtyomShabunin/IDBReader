"""
Вспомогательные функции для чтения данных в формате little-endian
"""

import struct


def read_u32_le(b: bytes, offset: int) -> int:
    """Читает беззнаковое 32-битное целое число в формате little-endian"""
    return struct.unpack_from("<I", b, offset)[0]


def read_i32_le(b: bytes, offset: int) -> int:
    """Читает знаковое 32-битное целое число в формате little-endian"""
    return struct.unpack_from("<i", b, offset)[0]


def read_f32_le(b: bytes, offset: int) -> float:
    """Читает 32-битное число с плавающей точкой в формате little-endian"""
    return struct.unpack_from("<f", b, offset)[0]
