#!/usr/bin/env python3
"""
Восстановление базы данных YarPGU из backup и извлечение списка всех тегов
"""

import subprocess
import tempfile
import os
import shutil
import time
import tarfile
from collections import defaultdict
import sys


def prepare_backup_structure(backup_dir, temp_backup_dir):
    """Подготавливает структуру backup для восстановления"""
    print("Подготовка структуры backup...", file=sys.stderr)
    
    # Копируем meta файл
    meta_file = os.path.join(backup_dir, 'meta.00')
    if os.path.exists(meta_file):
        shutil.copy2(meta_file, os.path.join(temp_backup_dir, 'meta.00'))
        print("  Скопирован meta.00", file=sys.stderr)
    
    # Распаковываем все tar архивы в одну директорию
    backup_files = []
    for file in os.listdir(backup_dir):
        file_path = os.path.join(backup_dir, file)
        if os.path.isfile(file_path) and not file.startswith('meta.'):
            try:
                with tarfile.open(file_path, 'r') as tar:
                    backup_files.append((file, file_path))
            except:
                pass
    
    print(f"  Найдено backup файлов: {len(backup_files)}", file=sys.stderr)
    
    # Распаковываем все tar архивы
    for filename, file_path in backup_files:
        print(f"  Распаковка {filename}...", file=sys.stderr)
        with tarfile.open(file_path, 'r') as tar:
            tar.extractall(temp_backup_dir)
    
    return temp_backup_dir


def restore_backup(backup_dir, meta_dir, data_dir):
    """Восстанавливает backup базы данных YarPGU"""
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    
    os.makedirs(meta_dir, exist_ok=True)
    os.makedirs(data_dir, exist_ok=True)
    
    print("Восстановление метаданных...", file=sys.stderr)
    
    # Восстанавливаем метаданные
    cmd_meta = [
        influxd_path,
        "restore",
        "-metadir", meta_dir,
        backup_dir
    ]
    
    result_meta = subprocess.run(
        cmd_meta,
        capture_output=True,
        text=True,
        timeout=300
    )
    
    if result_meta.returncode != 0:
        print(f"Ошибка при восстановлении метаданных: {result_meta.stderr}", file=sys.stderr)
        return False
    
    print("  Метаданные восстановлены", file=sys.stderr)
    
    # Копируем TSM файлы напрямую в структуру data директории
    # InfluxDB ожидает структуру: data/database/retention_policy/shard_id/*.tsm
    print("Копирование TSM файлов в структуру данных...", file=sys.stderr)
    
    # Ищем TSM файлы в распакованной структуре
    tsm_files = []
    for root, dirs, files in os.walk(backup_dir):
        for file in files:
            if file.endswith('.tsm') and 'YarPGU' in root:
                tsm_files.append((os.path.join(root, file), root))
    
    if tsm_files:
        print(f"  Найдено {len(tsm_files)} TSM файлов", file=sys.stderr)
        
        # Копируем TSM файлы, сохраняя структуру
        for tsm_file, source_dir in tsm_files:
            # Извлекаем путь: YarPGU/autogen/shard_id/file.tsm
            rel_path = os.path.relpath(tsm_file, backup_dir)
            # Убираем YarPGU из начала пути, так как создадим директорию
            if rel_path.startswith('YarPGU/'):
                rel_path = rel_path[7:]  # Убираем 'YarPGU/'
            
            # Создаем целевую директорию
            target_dir = os.path.join(data_dir, "YarPGU", os.path.dirname(rel_path))
            os.makedirs(target_dir, exist_ok=True)
            
            # Копируем файл
            target_file = os.path.join(data_dir, "YarPGU", rel_path)
            shutil.copy2(tsm_file, target_file)
        
        print(f"  TSM файлы скопированы в {data_dir}/YarPGU", file=sys.stderr)
        return True
    else:
        print("  TSM файлы не найдены", file=sys.stderr)
        return True  # Продолжаем с метаданными


def start_influxdb(meta_dir, data_dir, wal_dir):
    """Запускает InfluxDB сервер"""
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    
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
        [influxd_path, "-config", config_file],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    
    # Ждем запуска сервера
    print("Запуск InfluxDB сервера...", file=sys.stderr)
    for i in range(30):
        time.sleep(1)
        try:
            result = subprocess.run(
                ["curl", "-s", "http://localhost:8086/ping"],
                timeout=2,
                capture_output=True
            )
            if result.returncode == 0:
                print("  Сервер запущен", file=sys.stderr)
                return process
        except:
            pass
    
    print("  Сервер запущен (возможно)", file=sys.stderr)
    return process


def query_series(influx_path, database="YarPGU"):
    """Запрашивает список серий из базы данных"""
    queries = [
        "SHOW SERIES",
        "SHOW SERIES LIMIT 10000",
    ]
    
    for query in queries:
        cmd = [
            influx_path,
            "-database", database,
            "-execute", query,
            "-format", "csv"
        ]
        
        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=120
            )
            
            if result.returncode == 0 and result.stdout.strip():
                lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
                if len(lines) > 1:
                    print(f"  Получено {len(lines)-1} серий через запрос: {query}", file=sys.stderr)
                    return lines[1:]  # Пропускаем заголовок
        except Exception as e:
            print(f"  Ошибка запроса {query}: {e}", file=sys.stderr)
            continue
    
    return []


def main():
    backup_dir = '/Users/artyom/databases_influx/YarPGU_database'
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    influx_path = "/opt/homebrew/opt/influxdb@1/bin/influx"
    
    if not os.path.exists(influxd_path):
        print(f"Ошибка: {influxd_path} не найден", file=sys.stderr)
        print("Установите InfluxDB: brew install influxdb@1", file=sys.stderr)
        sys.exit(1)
    
    with tempfile.TemporaryDirectory(prefix='influxdb_yarPGU_') as temp_dir:
        # Подготавливаем backup структуру
        temp_backup_dir = os.path.join(temp_dir, "backup")
        os.makedirs(temp_backup_dir, exist_ok=True)
        
        prepare_backup_structure(backup_dir, temp_backup_dir)
        
        # Восстанавливаем backup
        meta_dir = os.path.join(temp_dir, "meta")
        data_dir = os.path.join(temp_dir, "data")
        wal_dir = os.path.join(temp_dir, "wal")
        
        os.makedirs(meta_dir, exist_ok=True)
        os.makedirs(data_dir, exist_ok=True)
        os.makedirs(wal_dir, exist_ok=True)
        
        if not restore_backup(temp_backup_dir, meta_dir, data_dir):
            print("Не удалось восстановить backup", file=sys.stderr)
            return
        
        # Запускаем InfluxDB сервер
        server = start_influxdb(meta_dir, data_dir, wal_dir)
        
        try:
            # Даем серверу время на полный запуск
            time.sleep(5)
            
            # Запрашиваем список серий
            print("Запрос списка тегов из базы YarPGU...", file=sys.stderr)
            series = query_series(influx_path, database="YarPGU")
            
            if series:
                # Группируем по measurement
                by_measurement = defaultdict(list)
                for s in series:
                    # Формат: measurement,tag1=val1,tag2=val2 field или просто measurement,field
                    parts = s.split(',')
                    if parts:
                        measurement = parts[0]
                        by_measurement[measurement].append(s)
                
                # Выводим результаты
                print(f"\n{'='*80}")
                print(f"БАЗА ДАННЫХ: YarPGU")
                print(f"ВСЕГО НАЙДЕНО УНИКАЛЬНЫХ ТЕГОВ: {len(series)}")
                print(f"{'='*80}\n")
                
                print("Теги сгруппированы по измерениям (measurements):\n")
                
                for measurement in sorted(by_measurement.keys()):
                    tags = by_measurement[measurement]
                    print(f"{measurement} ({len(tags)} тегов):")
                    for tag in tags[:100]:  # Показываем первые 100
                        print(f"  - {tag}")
                    if len(tags) > 100:
                        print(f"  ... и ещё {len(tags) - 100} тегов")
                    print()
            else:
                print("Не удалось получить список тегов", file=sys.stderr)
                print("Возможно, данные не были полностью восстановлены", file=sys.stderr)
        
        finally:
            # Останавливаем сервер
            server.terminate()
            try:
                server.wait(timeout=10)
            except:
                server.kill()


if __name__ == '__main__':
    main()
