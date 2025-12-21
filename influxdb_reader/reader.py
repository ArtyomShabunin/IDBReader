"""
Основной класс для чтения backup баз данных InfluxDB
Использует официальные инструменты InfluxDB для восстановления и чтения данных
"""

import os
import tempfile
import shutil
import subprocess
import time
import atexit
import signal
from typing import Dict, List, Optional
import pandas as pd
from pathlib import Path
import sys

# Глобальный реестр для отслеживания активных экземпляров (для очистки при выходе)
_active_readers = []

def _cleanup_all_readers():
    """Очищает все активные читатели при выходе из процесса"""
    for reader in _active_readers[:]:  # Копируем список для безопасной итерации
        try:
            reader.close()
        except:
            pass
    _active_readers.clear()

# Регистрируем функцию очистки при выходе
atexit.register(_cleanup_all_readers)


class InfluxDBReader:
    """
    Чтение backup базы данных InfluxDB:
    - восстанавливает backup используя influxd restore
    - запускает временный InfluxDB сервер
    - предоставляет доступ к измерениям и временным рядам через influx CLI
    """

    def __init__(self, backup_dir: str, database: str = None, cleanup: bool = True, temp_dir: str = None):
        """
        Инициализация читателя
        
        Args:
            backup_dir: Путь к директории с backup файлами InfluxDB
            database: Имя базы данных (если None, будет определена автоматически)
            cleanup: Удалять временные файлы при закрытии (по умолчанию True)
            temp_dir: Путь к временной директории для восстановления backup (по умолчанию используется системная temp)
        """
        self.backup_dir = Path(backup_dir)
        self.database = database
        self.cleanup = cleanup
        self._custom_temp_dir = temp_dir
        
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
        
        # Очищаем старые процессы InfluxDB перед созданием нового
        self._cleanup_stale_resources()
        
        # Регистрируем себя в глобальном реестре для очистки при выходе
        _active_readers.append(self)
        
        # Восстанавливаем backup и запускаем сервер
        try:
            self._restore_and_start()
            
            # КРИТИЧЕСКАЯ ПРОВЕРКА: Убеждаемся, что сервер действительно запущен и работает
            # Проверяем, что атрибуты были установлены
            if not hasattr(self, '_server_process'):
                raise RuntimeError(
                    "КРИТИЧЕСКАЯ ОШИБКА: _server_process не был создан. "
                    "_restore_and_start() не выполнился полностью."
                )
            
            server_process = getattr(self, '_server_process', None)
            
            # Проверка 1: Процесс должен быть создан
            if server_process is None:
                error_msg = "InfluxDB сервер не был запущен. _server_process не установлен после _restore_and_start()."
                if hasattr(self, '_data_dir') and self._data_dir and os.path.exists(self._data_dir):
                    log_file = os.path.join(self._data_dir, "influxd.log")
                    if os.path.exists(log_file):
                        try:
                            with open(log_file, 'r') as f:
                                logs = f.read()
                                if logs:
                                    error_msg += f"\nПоследние строки лога:\n{logs[-1000:]}"
                        except:
                            pass
                raise RuntimeError(error_msg)
            
            # Проверка 2: Процесс должен работать
            if server_process.poll() is not None:
                error_msg = f"InfluxDB сервер завершился с кодом {server_process.returncode}."
                if hasattr(self, '_data_dir') and self._data_dir and os.path.exists(self._data_dir):
                    log_file = os.path.join(self._data_dir, "influxd.log")
                    if os.path.exists(log_file):
                        try:
                            with open(log_file, 'r') as f:
                                logs = f.read()
                                if logs:
                                    error_msg += f"\nПоследние строки лога:\n{logs[-1000:]}"
                        except:
                            pass
                raise RuntimeError(error_msg)
            
            # Проверка 3: Сервер должен отвечать на ping
            if not self._check_server_running():
                error_msg = "InfluxDB сервер не отвечает на ping, хотя процесс работает."
                if hasattr(self, '_data_dir') and self._data_dir and os.path.exists(self._data_dir):
                    log_file = os.path.join(self._data_dir, "influxd.log")
                    if os.path.exists(log_file):
                        try:
                            with open(log_file, 'r') as f:
                                logs = f.read()
                                if logs:
                                    error_msg += f"\nПоследние строки лога:\n{logs[-1000:]}"
                        except:
                            pass
                raise RuntimeError(
                    f"{error_msg} "
                    "Возможные причины: нехватка места на диске при восстановлении backup, "
                    "порт 8086 занят другим процессом, или ошибка при восстановлении данных. "
                    "Проверьте логи и убедитесь, что у вас достаточно свободного места на диске."
                )
        except Exception as e:
            # При ошибке инициализации очищаем ресурсы
            # ВАЖНО: Сохраняем информацию об ошибке перед очисткой
            error_type = type(e).__name__
            error_msg = str(e)
            try:
                self.close()
            except:
                pass  # Игнорируем ошибки при очистке
            # Пробрасываем исходную ошибку - это предотвратит создание объекта
            raise
    
    def _cleanup_stale_resources(self):
        """Очищает зависшие процессы InfluxDB и временные директории"""
        # Находим процессы influxd, которые используют порт 8086
        try:
            # Проверяем, есть ли процесс на порту 8086
            result = subprocess.run(
                ["lsof", "-ti", ":8086"],
                capture_output=True,
                text=True,
                timeout=5
            )
            if result.returncode == 0 and result.stdout.strip():
                pids = [int(pid) for pid in result.stdout.strip().split('\n') if pid.strip()]
                for pid in pids:
                    try:
                        # Проверяем, что это действительно influxd
                        proc_info = subprocess.run(
                            ["ps", "-p", str(pid), "-o", "comm="],
                            capture_output=True,
                            text=True,
                            timeout=2
                        )
                        if 'influxd' in proc_info.stdout.lower():
                            print(f"Обнаружен зависший процесс influxd (PID {pid}), завершаем...", file=sys.stderr)
                            try:
                                os.kill(pid, signal.SIGTERM)
                                time.sleep(2)
                                # Если процесс еще жив, убиваем принудительно
                                try:
                                    os.kill(pid, 0)  # Проверяем, существует ли процесс
                                    os.kill(pid, signal.SIGKILL)
                                except ProcessLookupError:
                                    pass  # Процесс уже завершен
                            except (ProcessLookupError, PermissionError):
                                pass  # Процесс уже завершен или нет прав
                    except (ValueError, subprocess.TimeoutExpired):
                        continue
        except (FileNotFoundError, subprocess.TimeoutExpired):
            # lsof может быть недоступен, это нормально
            pass
        
        # Очищаем старые временные директории influxdb_reader
        try:
            temp_base = tempfile.gettempdir()
            # Ищем директории influxdb_reader старше 1 часа
            import glob
            pattern = os.path.join(temp_base, "influxdb_reader_*")
            for temp_dir in glob.glob(pattern):
                try:
                    # Проверяем время модификации (старше 1 часа)
                    mtime = os.path.getmtime(temp_dir)
                    if time.time() - mtime > 3600:  # 1 час
                        shutil.rmtree(temp_dir, ignore_errors=True)
                except:
                    pass
        except:
            pass
    
    def __init__(self, backup_dir: str, database: str = None, cleanup: bool = True, temp_dir: str = None):
        """
        Инициализация читателя
        
        Args:
            backup_dir: Путь к директории с backup файлами InfluxDB
            database: Имя базы данных (если None, будет определена автоматически)
            cleanup: Удалять временные файлы при закрытии (по умолчанию True)
            temp_dir: Путь к временной директории для восстановления backup (по умолчанию используется системная temp)
        """
        self.backup_dir = Path(backup_dir)
        self.database = database
        self.cleanup = cleanup
        self._custom_temp_dir = temp_dir
        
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
        
        # Очищаем старые процессы InfluxDB перед созданием нового
        self._cleanup_stale_resources()
        
        # Регистрируем себя в глобальном реестре для очистки при выходе
        _active_readers.append(self)
        
        # Восстанавливаем backup и запускаем сервер
        try:
            self._restore_and_start()
            
            # КРИТИЧЕСКАЯ ПРОВЕРКА: Убеждаемся, что сервер действительно запущен и работает
            # Проверяем, что атрибуты были установлены
            if not hasattr(self, '_server_process'):
                raise RuntimeError(
                    "КРИТИЧЕСКАЯ ОШИБКА: _server_process не был создан. "
                    "_restore_and_start() не выполнился полностью."
                )
            
            server_process = getattr(self, '_server_process', None)
            
            # Проверка 1: Процесс должен быть создан
            if server_process is None:
                error_msg = "InfluxDB сервер не был запущен. _server_process не установлен после _restore_and_start()."
                if hasattr(self, '_data_dir') and self._data_dir and os.path.exists(self._data_dir):
                    log_file = os.path.join(self._data_dir, "influxd.log")
                    if os.path.exists(log_file):
                        try:
                            with open(log_file, 'r') as f:
                                logs = f.read()
                                if logs:
                                    error_msg += f"\nПоследние строки лога:\n{logs[-1000:]}"
                        except:
                            pass
                raise RuntimeError(error_msg)
            
            # Проверка 2: Процесс должен работать
            if server_process.poll() is not None:
                error_msg = f"InfluxDB сервер завершился с кодом {server_process.returncode}."
                if hasattr(self, '_data_dir') and self._data_dir and os.path.exists(self._data_dir):
                    log_file = os.path.join(self._data_dir, "influxd.log")
                    if os.path.exists(log_file):
                        try:
                            with open(log_file, 'r') as f:
                                logs = f.read()
                                if logs:
                                    error_msg += f"\nПоследние строки лога:\n{logs[-1000:]}"
                        except:
                            pass
                raise RuntimeError(error_msg)
            
            # Проверка 3: Сервер должен отвечать на ping
            if not self._check_server_running():
                error_msg = "InfluxDB сервер не отвечает на ping, хотя процесс работает."
                if hasattr(self, '_data_dir') and self._data_dir and os.path.exists(self._data_dir):
                    log_file = os.path.join(self._data_dir, "influxd.log")
                    if os.path.exists(log_file):
                        try:
                            with open(log_file, 'r') as f:
                                logs = f.read()
                                if logs:
                                    error_msg += f"\nПоследние строки лога:\n{logs[-1000:]}"
                        except:
                            pass
                raise RuntimeError(
                    f"{error_msg} "
                    "Возможные причины: нехватка места на диске при восстановлении backup, "
                    "порт 8086 занят другим процессом, или ошибка при восстановлении данных. "
                    "Проверьте логи и убедитесь, что у вас достаточно свободного места на диске."
                )
        except Exception as e:
            # При ошибке инициализации очищаем ресурсы
            # ВАЖНО: Сохраняем информацию об ошибке перед очисткой
            error_type = type(e).__name__
            error_msg = str(e)
            try:
                self.close()
            except:
                pass  # Игнорируем ошибки при очистке
            # Пробрасываем исходную ошибку - это предотвратит создание объекта
            raise
    
    def _find_influxd(self) -> Optional[str]:
        """Находит путь к influxd"""
        # Приоритетно проверяем conda окружение в текущем проекте
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        conda_paths = [
            os.path.join(project_root, ".conda", "bin", "influxd"),  # Приоритет: проект .conda
            os.path.join(os.getcwd(), ".conda", "bin", "influxd"),
        ]
        
        # Если backup_dir установлен, проверяем и относительно него
        if hasattr(self, 'backup_dir') and self.backup_dir:
            backup_parent = str(self.backup_dir.parent)
            conda_paths.insert(0, os.path.join(backup_parent, ".conda", "bin", "influxd"))
        
        for conda_path in conda_paths:
            if os.path.exists(conda_path):
                return conda_path
        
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
        # Приоритетно проверяем conda окружение в текущем проекте
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        conda_paths = [
            os.path.join(project_root, ".conda", "bin", "influx"),  # Приоритет: проект .conda
            os.path.join(os.getcwd(), ".conda", "bin", "influx"),
        ]
        
        # Если backup_dir установлен, проверяем и относительно него
        if hasattr(self, 'backup_dir') and self.backup_dir:
            backup_parent = str(self.backup_dir.parent)
            conda_paths.insert(0, os.path.join(backup_parent, ".conda", "bin", "influx"))
        
        for conda_path in conda_paths:
            if os.path.exists(conda_path):
                return conda_path
        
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
        
        # Для больших баз данных лучше перенаправить логи в файл, чтобы не переполнять буфер
        log_file = os.path.join(data_dir, "influxd.log")
        with open(log_file, 'w') as log_f:
            process = subprocess.Popen(
                [self.influxd_path, "-config", config_file],
                stdout=log_f,
                stderr=subprocess.STDOUT,
                text=True
            )
        
        # Ждем запуска сервера
        for i in range(60):  # Увеличено время ожидания до 60 секунд
            # Проверяем, что процесс еще работает
            if process.poll() is not None:
                # Процесс завершился - читаем логи
                try:
                    with open(log_file, 'r') as f:
                        logs = f.read()
                        if logs:
                            print(f"Ошибка запуска influxd. Логи:\n{logs[-2000:]}", file=sys.stderr)
                except:
                    pass
                raise RuntimeError(f"InfluxDB сервер завершился с кодом {process.returncode}. Проверьте логи в {log_file}")
            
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
        
        # Если не запустился за 60 секунд, проверяем процесс
        if process.poll() is not None:
            try:
                with open(log_file, 'r') as f:
                    logs = f.read()
                    if logs:
                        print(f"Ошибка запуска influxd. Логи:\n{logs[-2000:]}", file=sys.stderr)
            except:
                pass
            raise RuntimeError(f"InfluxDB сервер не запустился за 60 секунд. Код завершения: {process.returncode}. Проверьте логи в {log_file}")
        
        return process
    
    def _restore_and_start(self):
        """Восстанавливает backup и запускает сервер"""
        # Определяем, куда будем восстанавливать backup
        if self._custom_temp_dir:
            # Используем указанную пользователем директорию
            os.makedirs(self._custom_temp_dir, exist_ok=True)
            self._temp_dir = os.path.join(self._custom_temp_dir, f'influxdb_reader_{os.getpid()}')
            os.makedirs(self._temp_dir, exist_ok=True)
            # Проверяем место на диске для temp_dir
            check_path = self._temp_dir
        else:
            # Используем системную временную директорию
            self._temp_dir = tempfile.mkdtemp(prefix='influxdb_reader_')
            # Проверяем место на диске для temp_dir
            check_path = self._temp_dir
        
        # Проверяем наличие свободного места на диске, где будет восстановление
        import shutil
        try:
            stat = shutil.disk_usage(check_path)
            free_gb = stat.free / (1024**3)
            # Быстрая оценка размера backup (проверяем только размер файлов в корне, не рекурсивно)
            backup_size_gb = sum(f.stat().st_size for f in self.backup_dir.iterdir() if f.is_file()) / (1024**3)
            required_gb = backup_size_gb * 2.5  # Нужно примерно в 2.5 раза больше места для безопасности
            
            if free_gb < required_gb:
                raise RuntimeError(
                    f"Недостаточно места на диске для восстановления backup. "
                    f"Необходимо: {required_gb:.2f} GB, доступно: {free_gb:.2f} GB. "
                    f"Попробуйте указать temp_dir на диске с достаточным местом или освободите место на текущем диске."
                )
        except RuntimeError:
            # Пробрасываем RuntimeError дальше
            raise
        except Exception as e:
            # Другие ошибки при проверке места игнорируем (может быть проблема с правами доступа)
            print(f"Предупреждение: не удалось проверить свободное место: {e}", file=sys.stderr)
        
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
        try:
            self._server_process = self._start_server(self._meta_dir, self._data_dir, self._wal_dir)
        except Exception as e:
            # Если сервер не запустился, выбрасываем ошибку
            raise RuntimeError(
                f"Не удалось запустить InfluxDB сервер: {e}. "
                "Возможно, нехватка места на диске или ошибка при восстановлении backup."
            )
        
        # Проверяем, что процесс был создан
        if not self._server_process:
            raise RuntimeError(
                "InfluxDB сервер не был запущен. "
                "_start_server() вернул None."
            )
        
        # Проверяем, что сервер действительно запустился
        # _start_server уже ждет запуска до 60 секунд, но проверим еще раз
        server_ready = False
        for i in range(30):
            # Проверяем, что процесс еще работает
            if self._server_process and self._server_process.poll() is not None:
                # Процесс завершился до того, как мы проверили ping
                break
            try:
                result = subprocess.run(
                    ["curl", "-s", "http://localhost:8086/ping"],
                    timeout=2,
                    capture_output=True
                )
                if result.returncode == 0:
                    server_ready = True
                    break
            except:
                pass
            time.sleep(1)
        
        if not server_ready:
            # Проверяем, жив ли процесс
            if not self._server_process:
                raise RuntimeError(
                    "InfluxDB сервер не был запущен. "
                    "Возможно, произошла ошибка при восстановлении backup (нехватка места на диске)."
                )
            elif self._server_process.poll() is not None:
                # Процесс завершился
                log_file = os.path.join(self._data_dir, "influxd.log")
                error_msg = f"InfluxDB сервер завершился с кодом {self._server_process.returncode}."
                if os.path.exists(log_file):
                    try:
                        with open(log_file, 'r') as f:
                            logs = f.read()
                            if logs:
                                error_msg += f"\nПоследние строки лога:\n{logs[-1000:]}"
                    except:
                        pass
                raise RuntimeError(error_msg)
            else:
                raise RuntimeError(
                    "InfluxDB сервер не ответил на ping после 30 секунд ожидания. "
                    "Возможно, сервер еще запускается (это может занять несколько минут для больших баз данных), "
                    "или есть проблема с восстановлением backup (нехватка места на диске)."
                )
    
    def list_measurements(self) -> pd.DataFrame:
        """
        Возвращает DataFrame со списком всех измерений (measurements)
        
        Returns:
            DataFrame с колонками: measurement, series_count
        """
        # Инициализируем атрибуты, если они еще не созданы
        if not hasattr(self, '_measurements'):
            self._measurements = {}
        if not hasattr(self, '_series_keys'):
            self._series_keys = []
        
        # Для оптимизации: сразу используем SHOW SERIES, который быстрее и надежнее
        # чем SHOW MEASUREMENTS + множественные SHOW SERIES FROM
        if not self._measurements and not self._series_keys:
            # Загружаем все серии сразу - это намного быстрее
            self._load_series()
        
        # Если измерения еще не заполнены, загружаем их из серий
        if not self._measurements and self._series_keys:
            # Группируем серии по measurements
            for series_key in self._series_keys:
                parts = series_key.split(',')
                if parts:
                    measurement = parts[0]
                    if measurement not in self._measurements:
                        self._measurements[measurement] = []
                    self._measurements[measurement].append(series_key)
        
        # Если все еще пусто, пробуем старый способ (SHOW MEASUREMENTS)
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
        # Инициализируем атрибуты, если они еще не созданы
        if not hasattr(self, '_series_keys'):
            self._series_keys = []
        if not hasattr(self, '_measurements'):
            self._measurements = {}
        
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
        # Проверяем, запущен ли сервер
        if not self._check_server_running():
            print("Ошибка: InfluxDB сервер не запущен. Убедитесь, что reader был успешно инициализирован.", file=sys.stderr)
            return
        
        # Пробуем два варианта: с флагом -database и с синтаксисом ON
        cmd_variants = [
            [
                self.influx_path,
                "-database", self.database,
                "-execute", "SHOW MEASUREMENTS",
                "-format", "csv"
            ],
            [
                self.influx_path,
                "-execute", f'SHOW MEASUREMENTS ON "{self.database}"',
                "-format", "csv"
            ]
        ]
        
        last_error = None
        for cmd in cmd_variants:
            try:
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    timeout=600  # Увеличен таймаут до 10 минут для больших баз данных
                )
                
                if result.returncode != 0:
                    error_msg = result.stderr.strip() if result.stderr else "Неизвестная ошибка"
                    last_error = f"Ошибка при выполнении SHOW MEASUREMENTS (код возврата: {result.returncode}): {error_msg}"
                    if result.stdout:
                        last_error += f"\nВывод команды: {result.stdout[:500]}"
                    continue  # Пробуем следующий вариант команды
                
                # Парсим результат
                if not result.stdout or not result.stdout.strip():
                    last_error = "Команда SHOW MEASUREMENTS вернула пустой результат. Возможно, в базе данных нет измерений."
                    continue
                
                lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
                if not lines:
                    last_error = "Нет строк в результате SHOW MEASUREMENTS."
                    continue
                
                measurements = []
                # Пропускаем заголовок, если он есть
                start_idx = 0
                if len(lines) > 0 and ('name' in lines[0].lower() or 'measurement' in lines[0].lower()):
                    start_idx = 1
                
                for line in lines[start_idx:]:
                    if not line:
                        continue
                    parts = line.split(',')
                    # В CSV формате InfluxDB может быть: name,measurement_name или просто measurement_name
                    if len(parts) > 1:
                        # Берем вторую колонку (название измерения)
                        measurement = parts[1].strip().strip('"\'')
                    elif len(parts) == 1:
                        measurement = parts[0].strip().strip('"\'')
                    else:
                        continue
                    
                    if measurement and measurement.lower() not in ['name', 'measurement']:
                        measurements.append(measurement)
                
                if not measurements:
                    last_error = f"Не удалось извлечь измерения из результата. Вывод: {result.stdout[:500]}"
                    continue
                
                # Для оптимизации: вместо загрузки серий для каждого measurement отдельно,
                # просто сохраняем список measurements. Серии будут загружены по требованию
                # через _load_series() если нужно
                for measurement in measurements:
                    if measurement not in self._measurements:
                        self._measurements[measurement] = []
                
                # Успешно загрузили, выходим
                return
                
            except subprocess.TimeoutExpired as e:
                last_error = "Команда SHOW MEASUREMENTS превысила таймаут (10 минут). База данных может быть очень большой."
                continue  # Пробуем следующий вариант
            except Exception as e:
                last_error = f"Ошибка при загрузке измерений: {e}"
                import traceback
                traceback.print_exc(file=sys.stderr)
                continue
        
        # Если все варианты не сработали, выводим последнюю ошибку
        if last_error:
            print(f"Не удалось загрузить измерения. {last_error}", file=sys.stderr)
            print(f"Попробуйте использовать list_series() напрямую.", file=sys.stderr)
    
    def _check_server_running(self) -> bool:
        """Проверяет, запущен ли InfluxDB сервер"""
        try:
            result = subprocess.run(
                ["curl", "-s", "http://localhost:8086/ping"],
                timeout=2,
                capture_output=True
            )
            return result.returncode == 0
        except:
            return False
    
    def _load_series(self):
        """Загружает список всех серий из базы данных"""
        # Проверяем, запущен ли сервер
        if not self._check_server_running():
            print("Ошибка: InfluxDB сервер не запущен. Убедитесь, что reader был успешно инициализирован.", file=sys.stderr)
            return
        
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
                timeout=600  # Увеличен таймаут до 10 минут для больших баз данных
            )
            
            if result.returncode != 0:
                error_msg = result.stderr.strip() if result.stderr else "Неизвестная ошибка"
                print(f"Ошибка при выполнении SHOW SERIES (код возврата: {result.returncode}): {error_msg}", file=sys.stderr)
                if result.stdout:
                    print(f"Вывод команды: {result.stdout[:500]}", file=sys.stderr)
                return
            
            if not result.stdout or not result.stdout.strip():
                print(f"Предупреждение: команда SHOW SERIES вернула пустой результат.", file=sys.stderr)
                return
            
            lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
            if not lines:
                print(f"Предупреждение: нет строк в результате SHOW SERIES.", file=sys.stderr)
                return
            
            self._series_keys = []
            # Пропускаем заголовок
            start_idx = 0
            if len(lines) > 0 and ('key' in lines[0].lower() or 'series' in lines[0].lower()):
                start_idx = 1
            
            for line in lines[start_idx:]:
                if line and not line.startswith('key'):
                    # CSV формат: key,series_key или просто series_key
                    parts = line.split(',', 1)
                    if len(parts) > 1:
                        series_key = parts[1].strip().strip('"\'')
                    elif len(parts) == 1:
                        series_key = parts[0].strip().strip('"\'')
                    else:
                        continue
                    
                    if series_key:
                        self._series_keys.append(series_key)
            
            # Группируем по измерениям
            for series_key in self._series_keys:
                parts = series_key.split(',')
                if parts:
                    measurement = parts[0]
                    if measurement not in self._measurements:
                        self._measurements[measurement] = []
                    self._measurements[measurement].append(series_key)
                    
        except subprocess.TimeoutExpired as e:
            print(f"Ошибка: команда SHOW SERIES превысила таймаут (10 минут).", file=sys.stderr)
        except Exception as e:
            print(f"Ошибка при загрузке серий: {e}", file=sys.stderr)
            import traceback
            traceback.print_exc(file=sys.stderr)
    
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
                timeout=600  # Увеличен таймаут до 10 минут для больших измерений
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
        except subprocess.TimeoutExpired as e:
            print(f"Ошибка: команда SHOW SERIES для {measurement} превысила таймаут (10 минут).", file=sys.stderr)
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
            
            # ВАЖНО: Приоритетно включаем поле 'value', если оно есть
            # Формируем список полей для SELECT, обязательно включая 'value'
            fields_to_select = []
            if 'value' in field_names:
                fields_to_select.append('value')
            # Добавляем остальные поля (максимум 4, так как value уже включено)
            for f in field_names:
                if f != 'value' and len(fields_to_select) < 5:
                    fields_to_select.append(f)
            
            # Если value не найден, берем первые 5 полей
            if not fields_to_select:
                fields_to_select = field_names[:5]
            
            fields_str = ', '.join([f'"{f}"' for f in fields_to_select])
            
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
                # InfluxDB возвращает время в наносекундах, нужно указать unit='ns'
                try:
                    # Пробуем как число наносекунд
                    time_ns = int(time_str)
                    time_val = pd.to_datetime(time_ns, unit='ns')
                except (ValueError, OverflowError):
                    # Если не число, пробуем как строку даты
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
        """Закрывает читатель и очищает временные файлы
        
        Метод идемпотентен - можно вызывать несколько раз безопасно.
        """
        # Удаляем из глобального реестра
        try:
            if self in _active_readers:
                _active_readers.remove(self)
        except:
            pass
        
        # Сохраняем ссылку на temp_dir перед очисткой
        temp_dir_to_remove = getattr(self, '_temp_dir', None)
        
        # Останавливаем сервер
        server_process = getattr(self, '_server_process', None)
        if server_process:
            try:
                server_process.terminate()
                try:
                    server_process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    server_process.kill()
                    server_process.wait(timeout=5)
            except Exception as e:
                # Если процесс уже завершен или другие проблемы, игнорируем
                try:
                    if server_process and server_process.poll() is None:
                        server_process.kill()
                        server_process.wait(timeout=5)
                except:
                    pass
            finally:
                self._server_process = None
        
        # Удаляем временные файлы
        if self.cleanup and temp_dir_to_remove and os.path.exists(temp_dir_to_remove):
            try:
                shutil.rmtree(temp_dir_to_remove)
            except Exception as e:
                # Только выводим предупреждение, если stderr доступен
                try:
                    print(f"Предупреждение: не удалось удалить временную директорию {temp_dir_to_remove}: {e}", file=sys.stderr)
                except:
                    pass  # Игнорируем если stderr недоступен (например, при удалении объекта)
        
        # Очищаем ссылку на temp_dir, чтобы избежать повторного удаления
        self._temp_dir = None
    
    def __enter__(self):
        """Поддержка контекстного менеджера"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Очистка при выходе из контекста"""
        self.close()
    
    def __del__(self):
        """Деструктор - очистка при удалении объекта"""
        try:
            self.close()
        except:
            # Игнорируем все исключения в деструкторе
            pass
