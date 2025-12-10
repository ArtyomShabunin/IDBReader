"""
Класс для чтения архивов IDB файлов (несколько файлов из директории)
"""

import os
import glob
from pathlib import Path
from typing import List, Optional, Dict
import pandas as pd
from .reader import IDBReader


class IDBArchiveReader:
    """
    Читатель для архива IDB файлов (несколько файлов из директории)
    Автоматически находит все .IDB файлы в указанной директории и поддиректориях
    """
    
    def __init__(self, archive_path: str, language: str = "RU", recursive: bool = True):
        """
        Инициализация читателя архива
        
        Args:
            archive_path: Путь к директории с IDB файлами
            language: Язык для описаний тегов (по умолчанию "RU")
            recursive: Искать файлы рекурсивно в поддиректориях (по умолчанию True)
        """
        self.archive_path = Path(archive_path)
        self.language = language
        self.recursive = recursive
        
        if not self.archive_path.exists():
            raise ValueError(f"Директория не существует: {archive_path}")
        if not self.archive_path.is_dir():
            raise ValueError(f"Путь не является директорией: {archive_path}")
        
        # Находим все IDB файлы
        if recursive:
            pattern = "**/*.IDB"
        else:
            pattern = "*.IDB"
        
        self.idb_files = sorted(self.archive_path.glob(pattern))
        
        if len(self.idb_files) == 0:
            raise ValueError(f"Не найдено IDB файлов в директории: {archive_path}")
        
        print(f"Найдено IDB файлов: {len(self.idb_files)}")
        
        # Кеш для читателей файлов
        self._readers: Dict[str, IDBReader] = {}
    
    def _get_reader(self, file_path: Path) -> IDBReader:
        """Получает или создает читатель для файла"""
        file_str = str(file_path)
        if file_str not in self._readers:
            self._readers[file_str] = IDBReader(file_str, language=self.language)
        return self._readers[file_str]
    
    def list_files(self) -> pd.DataFrame:
        """Возвращает список всех найденных IDB файлов"""
        rows = []
        for file_path in self.idb_files:
            rows.append({
                "file_path": str(file_path),
                "file_name": file_path.name,
                "size_bytes": file_path.stat().st_size,
            })
        return pd.DataFrame(rows)
    
    def list_analog_tags(self, file_path: Optional[str] = None) -> pd.DataFrame:
        """
        Возвращает список всех аналоговых тегов из всех файлов архива
        
        Args:
            file_path: Если указан, возвращает теги только из этого файла.
                     Если None, собирает теги из всех файлов архива и возвращает уникальный список
        
        Returns:
            DataFrame со списком всех уникальных тегов из всех файлов
        """
        if file_path:
            reader = self._get_reader(Path(file_path))
            return reader.list_analog_tags()
        
        # Собираем теги из всех файлов
        all_tags = {}
        
        for file_path in self.idb_files:
            try:
                reader = self._get_reader(file_path)
                tags_df = reader.list_analog_tags()
                
                # Объединяем теги, приоритет отдаем более полным метаданным
                for _, row in tags_df.iterrows():
                    tag_name = row['tag']
                    if tag_name not in all_tags:
                        # Первое вхождение - сохраняем
                        all_tags[tag_name] = {
                            'tag': tag_name,
                            'tag_id': row['tag_id'],
                            'description': row['description'],
                            'engunit': row['engunit'],
                            'min': row['min'],
                            'max': row['max'],
                        }
                    else:
                        # Обновляем, если текущие метаданные более полные
                        existing = all_tags[tag_name]
                        # Обновляем описание, если текущее не пустое и существующее пустое
                        if not existing['description'] and row['description']:
                            existing['description'] = row['description']
                        # Обновляем единицу измерения, если текущая не пустая и существующая пустая
                        if not existing['engunit'] and row['engunit']:
                            existing['engunit'] = row['engunit']
            except Exception as e:
                # Пропускаем файлы с ошибками
                print(f"Предупреждение: не удалось прочитать теги из {file_path.name}: {e}")
                continue
        
        # Преобразуем в DataFrame
        if len(all_tags) == 0:
            return pd.DataFrame(columns=['tag', 'tag_id', 'description', 'engunit', 'min', 'max'])
        
        rows = list(all_tags.values())
        result_df = pd.DataFrame(rows)
        result_df = result_df.sort_values('tag').reset_index(drop=True)
        
        return result_df
    
    def read_analog_timeseries(
        self, 
        tag: str, 
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        min_quality: int = 1
    ) -> pd.DataFrame:
        """
        Читает временной ряд для указанного тега из всех файлов архива
        
        Args:
            tag: Имя тега
            start_date: Начальная дата в формате YYYYMMDD (опционально)
            end_date: Конечная дата в формате YYYYMMDD (опционально)
            min_quality: Минимальное значение качества данных
        
        Returns:
            DataFrame с объединенными данными из всех файлов, отсортированный по времени
        """
        all_data = []
        
        for file_path in self.idb_files:
            # Фильтрация по дате, если указана
            file_name = file_path.name
            if start_date or end_date:
                # Извлекаем дату из имени файла (формат: YYYYMMDD.IDB)
                date_str = file_name.replace(".IDB", "")
                if len(date_str) == 8 and date_str.isdigit():
                    if start_date and date_str < start_date:
                        continue
                    if end_date and date_str > end_date:
                        continue
            
            try:
                reader = self._get_reader(file_path)
                df = reader.read_analog_timeseries(tag, min_quality=min_quality)
                if len(df) > 0:
                    all_data.append(df)
            except KeyError:
                # Тег не найден в этом файле - пропускаем
                continue
            except Exception as e:
                print(f"Ошибка при чтении файла {file_path.name}: {e}")
                continue
        
        if len(all_data) == 0:
            raise ValueError(f"Тег '{tag}' не найден ни в одном файле архива")
        
        # Объединяем все данные и сортируем по времени
        result = pd.concat(all_data, ignore_index=True)
        result = result.sort_values("timestamp").reset_index(drop=True)
        
        return result
    
    def read_multiple_tags(
        self,
        tags: List[str],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        min_quality: int = 1
    ) -> Dict[str, pd.DataFrame]:
        """
        Читает временные ряды для нескольких тегов одновременно
        
        Args:
            tags: Список имен тегов
            start_date: Начальная дата в формате YYYYMMDD (опционально)
            end_date: Конечная дата в формате YYYYMMDD (опционально)
            min_quality: Минимальное значение качества данных
        
        Returns:
            Словарь {tag_name: DataFrame} с данными для каждого тега
        """
        result = {}
        for tag in tags:
            try:
                result[tag] = self.read_analog_timeseries(
                    tag, 
                    start_date=start_date,
                    end_date=end_date,
                    min_quality=min_quality
                )
            except Exception as e:
                print(f"Ошибка при чтении тега '{tag}': {e}")
                result[tag] = pd.DataFrame()
        
        return result
