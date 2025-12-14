#!/usr/bin/env python3
"""
Скрипт для восстановления backup InfluxDB и извлечения списка тегов
Распаковывает backup файлы и восстанавливает их, затем использует influx CLI для запросов
"""

import tarfile
import tempfile
import subprocess
import os
import shutil
import time
from pathlib import Path
import sys


def prepare_backup_structure(backup_dir, temp_backup_dir):
    """Подготавливает структуру backup для восстановления"""
    # InfluxDB restore ожидает определенную структуру
    # Распаковываем все tar архивы в одну директорию
    
    backup_files = []
    for file in os.listdir(backup_dir):
        file_path = os.path.join(backup_dir, file)
        if os.path.isfile(file_path) and not file.startswith('meta.'):
            try:
                with tarfile.open(file_path, 'r') as tar:
                    backup_files.append(file_path)
            except:
                pass
    
    # Создаем структуру для restore
    # Копируем meta файл
    meta_file = os.path.join(backup_dir, 'meta.00')
    if os.path.exists(meta_file):
        shutil.copy2(meta_file, os.path.join(temp_backup_dir, 'meta.00'))
    
    # Распаковываем все tar архивы
    for backup_file in backup_files:
        with tarfile.open(backup_file, 'r') as tar:
            tar.extractall(temp_backup_dir)
    
    return temp_backup_dir


def restore_backup(backup_dir, temp_influxdb_dir):
    """Восстанавливает backup во временную директорию InfluxDB"""
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    
    meta_dir = os.path.join(temp_influxdb_dir, "meta")
    data_dir = os.path.join(temp_influxdb_dir, "data")
    os.makedirs(meta_dir, exist_ok=True)
    os.makedirs(data_dir, exist_ok=True)
    
    print(f"Восстановление backup...", file=sys.stderr)
    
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
    
    print(f"Метаданные восстановлены", file=sys.stderr)
    
    # Восстанавливаем данные
    # Используем -newdb для создания новой базы при восстановлении
    database_name = "YarPGU"
    
    cmd_data = [
        influxd_path,
        "restore",
        "-database", database_name,
        "-newdb", database_name,
        "-datadir", data_dir,
        backup_dir
    ]
    
    result_data = subprocess.run(
        cmd_data,
        capture_output=True,
        text=True,
        timeout=600
    )
    
    if result_data.returncode != 0:
        print(f"Ошибка при восстановлении данных: {result_data.stderr}", file=sys.stderr)
        # Пробуем восстановить все базы
        print(f"Пробуем восстановить все базы...", file=sys.stderr)
        # Читаем список баз из метаданных или пробуем восстановить без указания конкретной базы
        # Для этого нужно использовать другой подход
        return False
    
    if result_data.returncode != 0:
        print(f"Ошибка при восстановлении данных: {result_data.stderr}", file=sys.stderr)
        return False
    
    print(f"Данные восстановлены", file=sys.stderr)
    return True


def start_influxdb_server(temp_influxdb_dir, port=8086):
    """Запускает InfluxDB сервер во временной директории"""
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    
    # Создаем конфигурационный файл
    config_file = os.path.join(temp_influxdb_dir, "influxdb.conf")
    
    config_content = f"""[meta]
  dir = "{os.path.join(temp_influxdb_dir, "meta")}"

[data]
  dir = "{os.path.join(temp_influxdb_dir, "data")}"
  wal-dir = "{os.path.join(temp_influxdb_dir, "wal")}"

[http]
  enabled = true
  bind-address = ":8086"
"""
    
    with open(config_file, 'w') as f:
        f.write(config_content)
    
    # Запускаем сервер
    cmd = [
        influxd_path,
        "-config", config_file
    ]
    
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    
    # Ждем запуска сервера
    time.sleep(5)
    
    return process


def query_series(influx_path, database="YarPGU"):
    """Запрашивает список серий из базы данных"""
    # Используем SHOW SERIES для получения списка всех серий
    query = f"SHOW SERIES"
    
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
            timeout=60
        )
        
        if result.returncode == 0:
            lines = result.stdout.strip().split('\n')
            # Пропускаем заголовок CSV
            series = [line.strip() for line in lines[1:] if line.strip()]
            return series
        else:
            print(f"Ошибка запроса: {result.stderr}", file=sys.stderr)
            return []
    except Exception as e:
        print(f"Ошибка при выполнении запроса: {e}", file=sys.stderr)
        return []


def main():
    backup_dir = '/Users/artyom/databases_influx/YarPGU_database'
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    influx_path = "/opt/homebrew/opt/influxdb@1/bin/influx"
    
    if not os.path.exists(influxd_path):
        print(f"Ошибка: {influxd_path} не найден", file=sys.stderr)
        sys.exit(1)
    
    with tempfile.TemporaryDirectory(prefix='influxdb_restore_') as temp_dir:
        # Подготавливаем backup структуру
        temp_backup_dir = os.path.join(temp_dir, "backup")
        os.makedirs(temp_backup_dir, exist_ok=True)
        
        print("Подготовка backup структуры...", file=sys.stderr)
        prepare_backup_structure(backup_dir, temp_backup_dir)
        
        # Восстанавливаем backup
        temp_influxdb_dir = os.path.join(temp_dir, "influxdb")
        if not restore_backup(temp_backup_dir, temp_influxdb_dir):
            print("Не удалось восстановить backup", file=sys.stderr)
            return
        
        # Запускаем InfluxDB сервер
        print("Запуск InfluxDB сервера...", file=sys.stderr)
        server_process = start_influxdb_server(temp_influxdb_dir)
        
        try:
            # Ждем еще немного для полного запуска
            time.sleep(3)
            
            # Запрашиваем список серий
            print("Запрос списка тегов...", file=sys.stderr)
            series = query_series(influx_path)
            
            if series:
                # Группируем по measurement
                from collections import defaultdict
                by_measurement = defaultdict(list)
                
                for s in series:
                    # Формат: measurement,tag1=val1,tag2=val2
                    parts = s.split(',')
                    if len(parts) > 0:
                        measurement = parts[0]
                        by_measurement[measurement].append(s)
                
                # Выводим результаты
                print(f"\n{'='*80}")
                print(f"ВСЕГО НАЙДЕНО УНИКАЛЬНЫХ ТЕГОВ: {len(series)}")
                print(f"{'='*80}\n")
                
                print("Теги сгруппированы по измерениям (measurements):\n")
                
                for measurement in sorted(by_measurement.keys()):
                    tags = by_measurement[measurement]
                    print(f"{measurement} ({len(tags)} тегов):")
                    for tag in tags[:30]:
                        print(f"  - {tag}")
                    if len(tags) > 30:
                        print(f"  ... и ещё {len(tags) - 30} тегов")
                    print()
            else:
                print("Не удалось получить список тегов", file=sys.stderr)
        
        finally:
            # Останавливаем сервер
            server_process.terminate()
            server_process.wait(timeout=10)


if __name__ == '__main__':
    main()
