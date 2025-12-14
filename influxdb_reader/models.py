"""
Модели данных для InfluxDB Reader
"""

from dataclasses import dataclass
from typing import Optional


@dataclass
class Measurement:
    """Измерение - содержит информацию о теге/серии данных"""
    measurement: str      # имя измерения (аналог таблицы)
    tags: dict           # словарь тегов (key-value пары)
    field: str           # имя поля
    series_key: str      # полный ключ серии (measurement + tags + field)
    
    def __repr__(self):
        return f"Measurement(measurement={self.measurement}, field={self.field}, tags={self.tags})"
