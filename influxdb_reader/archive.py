"""
Класс для работы с backup базами данных InfluxDB
Аналогичен IDBArchiveReader, но для InfluxDB
"""

from typing import List, Optional, Dict
import pandas as pd
from .reader import InfluxDBReader


class InfluxDBArchiveReader:
    """
    Читатель для backup базы данных InfluxDB
    Обертка над InfluxDBReader для удобства использования
    """
    
    def __init__(self, backup_path: str, database: str = None):
        """
        Инициализация читателя архива
        
        Args:
            backup_path: Путь к директории с backup файлами InfluxDB
            database: Имя базы данных (если None, будет определена автоматически)
        """
        self.reader = InfluxDBReader(backup_path, database=database, cleanup=True)
        self.backup_path = backup_path
        self.database = self.reader.database
    
    def list_measurements(self) -> pd.DataFrame:
        """
        Возвращает DataFrame со списком всех измерений (measurements)
        
        Returns:
            DataFrame с колонками: measurement, series_count
        """
        return self.reader.list_measurements()
    
    def list_series(self, measurement: Optional[str] = None) -> pd.DataFrame:
        """
        Возвращает DataFrame со списком всех серий (тегов)
        
        Args:
            measurement: Если указан, возвращает только серии для этого измерения
        
        Returns:
            DataFrame с колонками: series_key, measurement
        """
        return self.reader.list_series(measurement=measurement)
    
    def read_timeseries(
        self,
        series_key: Optional[str] = None,
        measurement: Optional[str] = None,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        limit: Optional[int] = None
    ) -> pd.DataFrame:
        """
        Читает временной ряд для указанной серии
        
        Args:
            series_key: Полный ключ серии
            measurement: Имя измерения
            start_time: Начальное время
            end_time: Конечное время
            limit: Ограничение количества точек данных
        
        Returns:
            DataFrame с колонками: time, value, series_key
        """
        return self.reader.read_timeseries(
            series_key=series_key,
            measurement=measurement,
            start_time=start_time,
            end_time=end_time,
            limit=limit
        )
    
    def read_multiple_series(
        self,
        series_keys: List[str],
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        limit: Optional[int] = None
    ) -> Dict[str, pd.DataFrame]:
        """
        Читает временные ряды для нескольких серий одновременно
        
        Args:
            series_keys: Список ключей серий
            start_time: Начальное время
            end_time: Конечное время
            limit: Ограничение количества точек данных
        
        Returns:
            Словарь {series_key: DataFrame} с данными для каждой серии
        """
        result = {}
        for series_key in series_keys:
            try:
                result[series_key] = self.read_timeseries(
                    series_key=series_key,
                    start_time=start_time,
                    end_time=end_time,
                    limit=limit
                )
            except Exception as e:
                print(f"Ошибка при чтении серии '{series_key}': {e}")
                result[series_key] = pd.DataFrame()
        
        return result
    
    def close(self):
        """Закрывает читатель"""
        self.reader.close()
    
    def __enter__(self):
        """Поддержка контекстного менеджера"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Очистка при выходе из контекста"""
        self.close()
    
    def __del__(self):
        """Деструктор"""
        self.close()
