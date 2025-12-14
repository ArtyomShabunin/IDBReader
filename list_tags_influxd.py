#!/usr/bin/env python3
"""
Скрипт для извлечения списка тегов из backup InfluxDB
Использует influxd inspect для прямого чтения TSM файлов
"""

import tarfile
import tempfile
import subprocess
import os
from collections import defaultdict
import sys


def extract_tsm_files(backup_file):
    """Распаковывает backup файл и возвращает список TSM файлов"""
    tsm_files = []
    
    with tempfile.TemporaryDirectory() as tmpdir:
        try:
            with tarfile.open(backup_file, 'r') as tar:
                tar.extractall(tmpdir)
            
            # Находим все TSM файлы
            for root, dirs, files in os.walk(tmpdir):
                for file in files:
                    if file.endswith('.tsm'):
                        tsm_files.append(os.path.join(root, file))
        except Exception as e:
            print(f"Ошибка при распаковке {backup_file}: {e}", file=sys.stderr)
    
    return tsm_files


def inspect_tsm_file(tsm_file):
    """Использует influxd inspect для извлечения информации о сериях из TSM файла"""
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    series_keys = []
    
    if not os.path.exists(influxd_path):
        print(f"Ошибка: {influxd_path} не найден", file=sys.stderr)
        return series_keys
    
    try:
        # Используем influxd inspect list-series для получения списка серий
        cmd = [
            influxd_path,
            "inspect",
            "list-series",
            tsm_file
        ]
        
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=120
        )
        
        if result.returncode == 0:
            lines = result.stdout.strip().split('\n')
            for line in lines:
                line = line.strip()
                if line and not line.startswith('#'):
                    series_keys.append(line)
        else:
            print(f"Ошибка при инспекции {os.path.basename(tsm_file)}: {result.stderr}", file=sys.stderr)
    
    except subprocess.TimeoutExpired:
        print(f"Таймаут при инспекции {os.path.basename(tsm_file)}", file=sys.stderr)
    except Exception as e:
        print(f"Ошибка при инспекции {os.path.basename(tsm_file)}: {e}", file=sys.stderr)
    
    return series_keys


def process_backup_directory(backup_dir):
    """Обрабатывает все backup файлы в директории"""
    all_series_keys = set()
    
    # Находим все backup файлы
    backup_files = []
    for file in os.listdir(backup_dir):
        file_path = os.path.join(backup_dir, file)
        if os.path.isfile(file_path) and not file.startswith('meta.'):
            try:
                # Проверяем, является ли tar архивом
                with tarfile.open(file_path, 'r') as tar:
                    backup_files.append((file, file_path))
            except:
                pass
    
    backup_files.sort()
    
    print(f"Найдено backup файлов: {len(backup_files)}\n", file=sys.stderr)
    
    # Обрабатываем каждый backup файл
    for i, (filename, file_path) in enumerate(backup_files, 1):
        print(f"Обработка {i}/{len(backup_files)}: {filename}...", file=sys.stderr)
        
        # Распаковываем и находим TSM файлы
        tsm_files = extract_tsm_files(file_path)
        print(f"  Найдено TSM файлов: {len(tsm_files)}", file=sys.stderr)
        
        # Инспектируем каждый TSM файл
        for tsm_file in tsm_files:
            series_keys = inspect_tsm_file(tsm_file)
            all_series_keys.update(series_keys)
            print(f"    {os.path.basename(tsm_file)}: найдено {len(series_keys)} серий", file=sys.stderr)
        
        print(f"  Всего уникальных тегов: {len(all_series_keys)}\n", file=sys.stderr)
    
    return all_series_keys


def main():
    backup_dir = '/Users/artyom/databases_influx/YarPGU_database'
    
    if not os.path.exists(backup_dir):
        print(f"Директория не найдена: {backup_dir}", file=sys.stderr)
        sys.exit(1)
    
    print("Извлечение тегов из backup файлов InfluxDB с помощью influxd inspect...\n", file=sys.stderr)
    
    all_series_keys = process_backup_directory(backup_dir)
    
    if not all_series_keys:
        print("Не удалось извлечь теги. Проверьте, что InfluxDB установлен правильно.", file=sys.stderr)
        return
    
    # Группируем по measurement
    by_measurement = defaultdict(list)
    for key in sorted(all_series_keys):
        # Парсим ключ серии: measurement,tag1=val1,tag2=val2 field
        # Или просто measurement,field
        parts = key.split(',')
        if len(parts) > 0:
            measurement = parts[0]
            by_measurement[measurement].append(key)
    
    # Выводим результаты
    print(f"\n{'='*80}")
    print(f"ВСЕГО НАЙДЕНО УНИКАЛЬНЫХ ТЕГОВ: {len(all_series_keys)}")
    print(f"{'='*80}\n")
    
    print("Теги сгруппированы по измерениям (measurements):\n")
    
    for measurement in sorted(by_measurement.keys()):
        tags = by_measurement[measurement]
        print(f"{measurement} ({len(tags)} тегов):")
        for tag in tags[:30]:  # Показываем первые 30
            print(f"  - {tag}")
        if len(tags) > 30:
            print(f"  ... и ещё {len(tags) - 30} тегов")
        print()


if __name__ == '__main__':
    main()
