"""
Основной класс для чтения backup баз данных InfluxDB
Использует официальные инструменты InfluxDB для восстановления и чтения данных
"""

import os
import tempfile
import shutil
import subprocess
import time
from typing import Dict, List, Optional
import pandas as pd
from pathlib import Path
import sys


class InfluxDBReader:
    """
    Чтение backup базы данных InfluxDB:
    - восстанавливает backup используя influxd restore
    - запускает временный InfluxDB сервер
    - предоставляет доступ к измерениям и временным рядам через influx CLI
    """

    def __init__(self, backup_dir: str, database: str = None, cleanup: bool = True):
        """
        Инициализация читателя
        
        Args:
            backup_dir: Путь к директории с backup файлами InfluxDB
            database: Имя базы данных (если None, будет определена автоматически)
            cleanup: Удалять временные файлы при закрытии (по умолчанию True)
        """
        self.backup_dir = Path(backup_dir)
        self.database = database
        self.cleanup = cleanup
        
        if not self.backup_dir.exists():
            raise FileNotFoundError(f"Директория не найдена: {backup_dir}")
        
        # Проверяем наличие InfluxDB инструментов
        self.influxd_path = self._find_influxd()
        self.influx_path = self._find_influx()
        
        if not self.influxd_path:
            raise RuntimeError(
                "InfluxDB не установлен. Установите его: brew install influxdb@1"
            )
        
        # Временные директории
        self._temp_dir = None
        self._meta_dir = None
        self._data_dir = None
        self._wal_dir = None
        self._server_process = None
        
        # Кеш для метаданных
        self._series_keys: List[str] = []
        self._measurements: Dict[str, List[str]] = {}
        
        # Восстанавливаем backup и запускаем сервер
        self._restore_and_start()
    
    def _find_influxd(self) -> Optional[str]:
        """Находит путь к influxd"""
        paths = [
            "/opt/homebrew/opt/influxdb@1/bin/influxd",
            "/usr/local/bin/influxd",
            "/usr/bin/influxd",
            "influxd"  # В PATH
        ]
        
        for path in paths:
            if os.path.exists(path) or shutil.which(path):
                return path
        return None
    
    def _find_influx(self) -> Optional[str]:
        """Находит путь к influx CLI"""
        paths = [
            "/opt/homebrew/opt/influxdb@1/bin/influx",
            "/usr/local/bin/influx",
            "/usr/bin/influx",
            "influx"  # В PATH
        ]
        
        for path in paths:
            if os.path.exists(path) or shutil.which(path):
                return path
        return None
    
    def _prepare_backup_structure(self, temp_backup_dir: str):
        """Подготавливает структуру backup для восстановления"""
        # Копируем meta файл
        meta_file = self.backup_dir / 'meta.00'
        if meta_file.exists():
            shutil.copy2(meta_file, os.path.join(temp_backup_dir, 'meta.00'))
        
        # Распаковываем все tar архивы
        backup_files = []
        for file in os.listdir(self.backup_dir):
            file_path = self.backup_dir / file
            if file_path.is_file() and not file.startswith('meta.'):
                try:
                    import tarfile
                    with tarfile.open(str(file_path), 'r') as tar:
                        backup_files.append(file_path)
                except:
                    pass
        
        # Распаковываем все tar архивы
        for file_path in backup_files:
            import tarfile
            with tarfile.open(str(file_path), 'r') as tar:
                tar.extractall(temp_backup_dir)
    
    def _restore_backup(self, temp_backup_dir: str, meta_dir: str, data_dir: str):
        """Восстанавливает backup"""
        # Восстанавливаем метаданные
        cmd_meta = [
            self.influxd_path,
            "restore",
            "-metadir", meta_dir,
            temp_backup_dir
        ]
        
        result_meta = subprocess.run(
            cmd_meta,
            capture_output=True,
            text=True,
            timeout=300
        )
        
        if result_meta.returncode != 0:
            raise RuntimeError(f"Ошибка при восстановлении метаданных: {result_meta.stderr}")
        
        # Определяем базу данных, если не указана
        if not self.database:
            databases = self._get_databases_from_meta(meta_dir)
            if databases:
                self.database = databases[0]  # Используем первую найденную
            else:
                raise RuntimeError("Не удалось определить базу данных из метаданных")
        
        # Копируем TSM файлы в структуру данных
        self._copy_tsm_files(temp_backup_dir, data_dir)
    
    def _get_databases_from_meta(self, meta_dir: str) -> List[str]:
        """Получает список баз данных из метаданных"""
        # Запускаем временный сервер для чтения метаданных
        temp_data_dir = tempfile.mkdtemp()
        temp_wal_dir = tempfile.mkdtemp()
        
        try:
            server = self._start_server(meta_dir, temp_data_dir, temp_wal_dir)
            time.sleep(3)
            
            try:
                cmd = [self.influx_path, "-execute", "SHOW DATABASES", "-format", "csv"]
                result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
                
                if result.returncode == 0:
                    lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
                    databases = []
                    for line in lines[1:]:  # Пропускаем заголовок
                        parts = line.split(',')
                        if len(parts) > 1:
                            db = parts[1]
                            if db != '_internal':
                                databases.append(db)
                    return databases
            finally:
                server.terminate()
                server.wait(timeout=5)
        finally:
            shutil.rmtree(temp_data_dir, ignore_errors=True)
            shutil.rmtree(temp_wal_dir, ignore_errors=True)
        
        return []
    
    def _copy_tsm_files(self, backup_dir: str, data_dir: str):
        """Копирует TSM файлы в структуру данных InfluxDB"""
        # Ищем TSM файлы в распакованной структуре
        tsm_files = []
        for root, dirs, files in os.walk(backup_dir):
            for file in files:
                if file.endswith('.tsm'):
                    if not self.database or self.database in root:
                        tsm_files.append((os.path.join(root, file), root))
        
        # Копируем TSM файлы, сохраняя структуру
        for tsm_file, source_dir in tsm_files:
            # Извлекаем путь относительно backup_dir
            rel_path = os.path.relpath(tsm_file, backup_dir)
            
            # Убираем имя базы из начала пути, если есть
            if self.database and rel_path.startswith(f'{self.database}/'):
                rel_path = rel_path[len(self.database) + 1:]
            
            # Создаем целевую директорию
            target_dir = os.path.join(data_dir, self.database, os.path.dirname(rel_path))
            os.makedirs(target_dir, exist_ok=True)
            
            # Копируем файл
            target_file = os.path.join(data_dir, self.database, rel_path)
            shutil.copy2(tsm_file, target_file)
    
    def _start_server(self, meta_dir: str, data_dir: str, wal_dir: str):
        """Запускает InfluxDB сервер"""
        config_file = os.path.join(data_dir, "influxdb.conf")
        
        config = f"""[meta]
  dir = "{meta_dir}"

[data]
  dir = "{data_dir}"
  wal-dir = "{wal_dir}"

[http]
  enabled = true
  bind-address = ":8086"
  log-enabled = false
"""
        
        with open(config_file, 'w') as f:
            f.write(config)
        
        process = subprocess.Popen(
            [self.influxd_path, "-config", config_file],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )
        
        # Ждем запуска сервера
        for i in range(30):
            time.sleep(1)
            try:
                result = subprocess.run(
                    ["curl", "-s", "http://localhost:8086/ping"],
                    timeout=2,
                    capture_output=True
                )
                if result.returncode == 0:
                    return process
            except:
                pass
        
        return process
    
    def _restore_and_start(self):
        """Восстанавливает backup и запускает сервер"""
        self._temp_dir = tempfile.mkdtemp(prefix='influxdb_reader_')
        
        temp_backup_dir = os.path.join(self._temp_dir, "backup")
        self._meta_dir = os.path.join(self._temp_dir, "meta")
        self._data_dir = os.path.join(self._temp_dir, "data")
        self._wal_dir = os.path.join(self._temp_dir, "wal")
        
        os.makedirs(temp_backup_dir, exist_ok=True)
        os.makedirs(self._meta_dir, exist_ok=True)
        os.makedirs(self._data_dir, exist_ok=True)
        os.makedirs(self._wal_dir, exist_ok=True)
        
        # Подготавливаем и восстанавливаем backup
        self._prepare_backup_structure(temp_backup_dir)
        self._restore_backup(temp_backup_dir, self._meta_dir, self._data_dir)
        
        # Запускаем сервер
        self._server_process = self._start_server(self._meta_dir, self._data_dir, self._wal_dir)
        time.sleep(5)  # Даем серверу время на запуск
    
    def list_measurements(self) -> pd.DataFrame:
        """
        Возвращает DataFrame со списком всех измерений (measurements)
        
        Returns:
            DataFrame с колонками: measurement, series_count
        """
        if not self._measurements:
            self._load_measurements()
        
        rows = []
        for measurement, series_keys in sorted(self._measurements.items()):
            rows.append({
                "measurement": measurement,
                "series_count": len(series_keys)
            })
        
        return pd.DataFrame(rows)
    
    def list_series(self, measurement: Optional[str] = None) -> pd.DataFrame:
        """
        Возвращает DataFrame со списком всех серий (тегов)
        
        Args:
            measurement: Если указан, возвращает только серии для этого измерения
        
        Returns:
            DataFrame с колонками: series_key, measurement
        """
        if not self._series_keys:
            self._load_series()
        
        if measurement:
            series = [s for s in self._series_keys if s.startswith(f"{measurement},")]
        else:
            series = self._series_keys
        
        rows = []
        for series_key in sorted(series):
            parts = series_key.split(',')
            measurement_name = parts[0] if parts else ""
            rows.append({
                "series_key": series_key,
                "measurement": measurement_name
            })
        
        return pd.DataFrame(rows)
    
    def _load_measurements(self):
        """Загружает список измерений из базы данных"""
        cmd = [
            self.influx_path,
            "-database", self.database,
            "-execute", "SHOW MEASUREMENTS",
            "-format", "csv"
        ]
        
        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=60
            )
            
            if result.returncode == 0:
                lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
                measurements = []
                for line in lines[1:]:  # Пропускаем заголовок
                    parts = line.split(',')
                    if len(parts) > 1:
                        measurements.append(parts[1])
                    elif len(parts) == 1:
                        measurements.append(parts[0])
                
                # Загружаем серии для каждого измерения
                for measurement in measurements:
                    self._load_series_for_measurement(measurement)
        except Exception as e:
            print(f"Ошибка при загрузке измерений: {e}", file=sys.stderr)
    
    def _load_series(self):
        """Загружает список всех серий из базы данных"""
        cmd = [
            self.influx_path,
            "-database", self.database,
            "-execute", "SHOW SERIES",
            "-format", "csv"
        ]
        
        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=120
            )
            
            if result.returncode == 0:
                lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
                self._series_keys = []
                for line in lines[1:]:  # Пропускаем заголовок
                    if line and not line.startswith('key'):
                        # CSV формат: key,series_key
                        parts = line.split(',', 1)
                        if len(parts) > 1:
                            self._series_keys.append(parts[1])
                        elif len(parts) == 1:
                            self._series_keys.append(parts[0])
                
                # Группируем по измерениям
                for series_key in self._series_keys:
                    parts = series_key.split(',')
                    if parts:
                        measurement = parts[0]
                        if measurement not in self._measurements:
                            self._measurements[measurement] = []
                        self._measurements[measurement].append(series_key)
        except Exception as e:
            print(f"Ошибка при загрузке серий: {e}", file=sys.stderr)
    
    def _load_series_for_measurement(self, measurement: str):
        """Загружает серии для конкретного измерения"""
        cmd = [
            self.influx_path,
            "-database", self.database,
            "-execute", f"SHOW SERIES FROM \"{measurement}\"",
            "-format", "csv"
        ]
        
        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=60
            )
            
            if result.returncode == 0:
                lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
                series_keys = []
                for line in lines[1:]:  # Пропускаем заголовок
                    if line:
                        parts = line.split(',', 1)
                        if len(parts) > 1:
                            series_keys.append(parts[1])
                        elif len(parts) == 1:
                            series_keys.append(parts[0])
                
                self._measurements[measurement] = series_keys
                self._series_keys.extend(series_keys)
        except Exception as e:
            print(f"Ошибка при загрузке серий для {measurement}: {e}", file=sys.stderr)
    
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
            series_key: Полный ключ серии (например, "measurement,tag1=val1")
            measurement: Имя измерения (если указан, возвращает все серии этого измерения)
            start_time: Начальное время в формате 'YYYY-MM-DD HH:MM:SS' или RFC3339
            end_time: Конечное время в формате 'YYYY-MM-DD HH:MM:SS' или RFC3339
            limit: Ограничение количества точек данных
        
        Returns:
            DataFrame с колонками: time, value, series_key
        """
        if series_key:
            # Парсим series_key: measurement,tag1=val1,tag2=val2
            parts = series_key.split(',')
            measurement_name = parts[0]
            
            # В InfluxDB нужно получить список полей для измерения
            # Сначала получаем поля через SHOW FIELD KEYS
            field_keys_cmd = [
                self.influx_path,
                "-database", self.database,
                "-execute", f'SHOW FIELD KEYS FROM "{measurement_name}"',
                "-format", "csv"
            ]
            
            field_names = []
            try:
                result = subprocess.run(field_keys_cmd, capture_output=True, text=True, timeout=30)
                if result.returncode == 0:
                    lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
                    for line in lines[1:]:  # Пропускаем заголовок
                        parts_line = line.split(',')
                        if len(parts_line) > 1:
                            field_names.append(parts_line[1])
                        elif len(parts_line) == 1 and parts_line[0] not in ['fieldKey', 'fieldType']:
                            field_names.append(parts_line[0])
            except:
                pass
            
            # Если не удалось получить поля, используем значение по умолчанию
            if not field_names:
                field_names = ['value']  # Стандартное имя поля
            
            # Формируем запрос с указанием полей
            fields_str = ', '.join([f'"{f}"' for f in field_names[:5]])  # Берем первые 5 полей
            
            queries_to_try = []
            
            # Вариант 1: SELECT field1, field2 FROM measurement WHERE tag1='val1' AND tag2='val2'
            if len(parts) > 1:
                tag_filters = []
                for part in parts[1:]:
                    if '=' in part:
                        tag_key, tag_value = part.split('=', 1)
                        # Экранируем кавычки в значениях
                        tag_value = tag_value.replace("'", "\\'")
                        tag_filters.append(f'"{tag_key}" = \'{tag_value}\'')
                
                if tag_filters:
                    query = f'SELECT {fields_str} FROM "{measurement_name}" WHERE ' + ' AND '.join(tag_filters)
                else:
                    query = f'SELECT {fields_str} FROM "{measurement_name}"'
            else:
                query = f'SELECT {fields_str} FROM "{measurement_name}"'
            
            queries_to_try.append(query)
            
            # Вариант 2: если первый не сработал, пробуем без фильтров по тегам
            queries_to_try.append(f'SELECT {fields_str} FROM "{measurement_name}"')
            
        elif measurement:
            # Получаем поля для измерения
            field_keys_cmd = [
                self.influx_path,
                "-database", self.database,
                "-execute", f'SHOW FIELD KEYS FROM "{measurement}"',
                "-format", "csv"
            ]
            
            field_names = []
            try:
                result = subprocess.run(field_keys_cmd, capture_output=True, text=True, timeout=30)
                if result.returncode == 0:
                    lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
                    for line in lines[1:]:
                        parts_line = line.split(',')
                        if len(parts_line) > 1:
                            field_names.append(parts_line[1])
                        elif len(parts_line) == 1 and parts_line[0] not in ['fieldKey', 'fieldType']:
                            field_names.append(parts_line[0])
            except:
                pass
            
            if not field_names:
                field_names = ['value']
            
            fields_str = ', '.join([f'"{f}"' for f in field_names[:5]])
            query = f'SELECT {fields_str} FROM "{measurement}"'
            queries_to_try = [query]
        else:
            raise ValueError("Необходимо указать series_key или measurement")
        
        # Добавляем временные ограничения и лимит к каждому запросу
        for i, query in enumerate(queries_to_try):
            # Добавляем временные ограничения
            if start_time or end_time:
                if 'WHERE' in query:
                    query += ' AND'
                else:
                    query += ' WHERE'
                
                conditions = []
                if start_time:
                    conditions.append(f"time >= '{start_time}'")
                if end_time:
                    conditions.append(f"time <= '{end_time}'")
                
                query += ' ' + ' AND '.join(conditions)
            
            # Добавляем лимит
            if limit:
                query += f' LIMIT {limit}'
            
            queries_to_try[i] = query
        
        # Пробуем выполнить запросы по очереди
        for query in queries_to_try:
            cmd = [
                self.influx_path,
                "-database", self.database,
                "-execute", query,
                "-format", "csv"
            ]
            
            try:
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    timeout=300
                )
                
                if result.returncode == 0 and result.stdout.strip():
                    # Парсим CSV результат
                    df = self._parse_query_result(result.stdout, series_key or measurement)
                    if len(df) > 0:
                        return df
            except Exception as e:
                continue
        
        # Если ничего не получилось, возвращаем пустой DataFrame
        return pd.DataFrame(columns=['time', 'value', 'series_key'])
    
    def _parse_query_result(self, csv_output: str, series_key: Optional[str]) -> pd.DataFrame:
        """Парсит результат запроса InfluxDB в DataFrame"""
        lines = [l.strip() for l in csv_output.strip().split('\n') if l.strip()]
        
        if len(lines) < 2:
            return pd.DataFrame(columns=['time', 'value', 'series_key'])
        
        # Парсим заголовок
        header = lines[0].split(',')
        
        # Находим колонки
        time_idx = None
        value_indices = []
        
        for i, col in enumerate(header):
            col_lower = col.lower()
            if col_lower == 'time':
                time_idx = i
            elif col_lower not in ['time', 'name', 'tags', 'key']:
                # Это поле с данными
                value_indices.append(i)
        
        if time_idx is None:
            return pd.DataFrame(columns=['time', 'value', 'series_key'])
        
        # Если нет полей данных, возвращаем пустой DataFrame
        if not value_indices:
            return pd.DataFrame(columns=['time', 'value', 'series_key'])
        
        # Парсим данные
        rows = []
        for line in lines[1:]:
            # CSV может содержать запятые в кавычках, используем более надежный парсинг
            parts = []
            current_part = ""
            in_quotes = False
            
            for char in line:
                if char == '"':
                    in_quotes = not in_quotes
                elif char == ',' and not in_quotes:
                    parts.append(current_part)
                    current_part = ""
                else:
                    current_part += char
            parts.append(current_part)
            
            if len(parts) <= max(time_idx, max(value_indices) if value_indices else 0):
                continue
            
            try:
                # Преобразуем время
                time_str = parts[time_idx].strip('"')
                time_val = pd.to_datetime(time_str)
                
                # Берем первое поле с данными
                value_str = parts[value_indices[0]].strip('"')
                
                # Преобразуем значение
                try:
                    value = float(value_str)
                except:
                    value = value_str
                
                rows.append({
                    'time': time_val,
                    'value': value,
                    'series_key': series_key or 'unknown'
                })
            except Exception as e:
                continue
        
        return pd.DataFrame(rows)
    
    def close(self):
        """Закрывает читатель и очищает временные файлы"""
        if self._server_process:
            self._server_process.terminate()
            try:
                self._server_process.wait(timeout=10)
            except:
                self._server_process.kill()
            self._server_process = None
        
        if self.cleanup and self._temp_dir and os.path.exists(self._temp_dir):
            try:
                shutil.rmtree(self._temp_dir)
            except Exception as e:
                print(f"Предупреждение: не удалось удалить временную директорию: {e}", file=sys.stderr)
    
    def __enter__(self):
        """Поддержка контекстного менеджера"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Очистка при выходе из контекста"""
        self.close()
    
    def __del__(self):
        """Деструктор - очистка при удалении объекта"""
        self.close()
