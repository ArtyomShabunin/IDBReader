"""
Модели данных для IDB Reader
"""

from dataclasses import dataclass


@dataclass
class SigMap:
    """Карта сигналов - содержит информацию о теге"""
    tag_id: int   # идентификатор тега
    offset: int   # смещение блока в файле (конфиг + данные)
    count: int    # счётчик (не всегда "кол-во записей", но связан с размерами блока)

    def __repr__(self):
        return f"SigMap(tag_id=0x{self.tag_id:X}, offset={self.offset}, count={self.count})"
