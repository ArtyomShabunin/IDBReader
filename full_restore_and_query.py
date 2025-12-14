#!/usr/bin/env python3
"""
Полное восстановление backup InfluxDB и извлечение списка тегов через influx CLI
"""

import subprocess
import tempfile
import os
import shutil
import time
import signal
from collections import defaultdict
import sys


def restore_meta(backup_dir, meta_dir):
    """Восстанавливает метаданные"""
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    
    os.makedirs(meta_dir, exist_ok=True)
    
    cmd = [influxd_path, "restore", "-metadir", meta_dir, backup_dir]
    
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    
    if result.returncode != 0:
        print(f"Ошибка: {result.stderr}", file=sys.stderr)
        return False
    
    return True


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
    
    # Ждем запуска
    for _ in range(30):  # до 30 секунд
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


def get_databases(influx_path):
    """Получает список баз данных"""
    cmd = [influx_path, "-execute", "SHOW DATABASES", "-format", "csv"]
    
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        if result.returncode == 0:
            lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
            # Пропускаем заголовок, извлекаем имена баз
            databases = []
            for line in lines[1:]:
                if line and not line.startswith('name'):
                    # CSV формат: name,database_name
                    parts = line.split(',')
                    if len(parts) > 1:
                        databases.append(parts[1])
                    elif len(parts) == 1:
                        databases.append(parts[0])
            return databases
    except Exception as e:
        print(f"Ошибка при получении списка баз: {e}", file=sys.stderr)
    return []


def query_series(influx_path, database=None):
    """Запрашивает список серий"""
    if database is None:
        # Получаем список баз данных
        databases = get_databases(influx_path)
        print(f"Найдено баз данных: {databases}", file=sys.stderr)
        if not databases:
            return []
        database = databases[0]  # Используем первую базу
    
    # Пробуем разные запросы
    queries = [
        "SHOW SERIES",
        "SHOW MEASUREMENTS",
        "SHOW SERIES LIMIT 1000"
    ]
    
    for query in queries:
        cmd = [
            influx_path,
            "-database", database,
            "-execute", query,
            "-format", "csv"
        ]
        
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
            
            if result.returncode == 0 and result.stdout.strip():
                lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
                if len(lines) > 1:
                    print(f"  Успешный запрос: {query}, получено {len(lines)-1} строк", file=sys.stderr)
                    return lines[1:]  # Пропускаем заголовок
        except:
            continue
    
    return []
    
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        
        if result.returncode == 0:
            lines = [l.strip() for l in result.stdout.strip().split('\n') if l.strip()]
            # Пропускаем заголовок
            return lines[1:] if len(lines) > 1 else []
        else:
            print(f"Ошибка запроса: {result.stderr}", file=sys.stderr)
            print(f"Вывод: {result.stdout}", file=sys.stderr)
            return []
    except Exception as e:
        print(f"Ошибка: {e}", file=sys.stderr)
        return []


def main():
    backup_dir = '/Users/artyom/databases_influx/YarPGU_database'
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    influx_path = "/opt/homebrew/opt/influxdb@1/bin/influx"
    
    with tempfile.TemporaryDirectory(prefix='influxdb_full_') as temp_dir:
        meta_dir = os.path.join(temp_dir, "meta")
        data_dir = os.path.join(temp_dir, "data")
        wal_dir = os.path.join(temp_dir, "wal")
        
        os.makedirs(meta_dir, exist_ok=True)
        os.makedirs(data_dir, exist_ok=True)
        os.makedirs(wal_dir, exist_ok=True)
        
        print("Восстановление метаданных...", file=sys.stderr)
        if not restore_meta(backup_dir, meta_dir):
            return
        
        print("Запуск InfluxDB сервера...", file=sys.stderr)
        server = start_influxdb(meta_dir, data_dir, wal_dir)
        
        try:
            time.sleep(5)  # Дополнительное время на запуск
            
            print("Запрос списка тегов...", file=sys.stderr)
            
            # Получаем список баз
            databases = get_databases(influx_path)
            print(f"Найдено баз данных: {databases}", file=sys.stderr)
            
            all_series = []
            for db in databases:
                if db != '_internal':  # Пропускаем служебную базу
                    print(f"Запрос серий из базы {db}...", file=sys.stderr)
                    series = query_series(influx_path, database=db)
                    if series:
                        all_series.extend(series)
                        print(f"  Найдено {len(series)} серий в {db}", file=sys.stderr)
            
            if all_series:
                series = all_series
            
            if series:
                by_measurement = defaultdict(list)
                for s in series:
                    parts = s.split(',')
                    if parts:
                        measurement = parts[0]
                        by_measurement[measurement].append(s)
                
                print(f"\n{'='*80}")
                print(f"ВСЕГО НАЙДЕНО УНИКАЛЬНЫХ ТЕГОВ: {len(series)}")
                print(f"{'='*80}\n")
                
                print("Теги сгруппированы по измерениям (measurements):\n")
                
                for measurement in sorted(by_measurement.keys()):
                    tags = by_measurement[measurement]
                    print(f"{measurement} ({len(tags)} тегов):")
                    for tag in tags[:50]:
                        print(f"  - {tag}")
                    if len(tags) > 50:
                        print(f"  ... и ещё {len(tags) - 50} тегов")
                    print()
            else:
                print("Не удалось получить список тегов", file=sys.stderr)
        
        finally:
            server.terminate()
            server.wait(timeout=10)


if __name__ == '__main__':
    main()
