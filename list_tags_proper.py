#!/usr/bin/env python3
"""
Скрипт для извлечения списка тегов из backup InfluxDB
Использует библиотеку influxio для правильного чтения TSM файлов
"""

import tarfile
import tempfile
import subprocess
import os
import re
from collections import defaultdict
import sys


def extract_tags_with_influxio(tsm_dir, output_file):
    """Использует influxio для экспорта данных в line protocol"""
    try:
        # Пробуем экспортировать через influxio
        # Нужно указать правильный путь к директории с TSM файлами
        cmd = ['influxio', 'copy', f'file://{tsm_dir}', f'file://{output_file}']
        
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=300
        )
        
        return result.returncode == 0
    except FileNotFoundError:
        return False
    except Exception as e:
        print(f"Ошибка influxio: {e}", file=sys.stderr)
        return False


def parse_line_protocol(lp_file):
    """Парсит line protocol и извлекает уникальные ключи серий"""
    series_keys = set()
    
    try:
        with open(lp_file, 'r', encoding='utf-8', errors='ignore') as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                
                # Формат line protocol: measurement,tag1=val1,tag2=val2 field=value timestamp
                # Нас интересует часть до пробела (measurement + tags)
                parts = line.split()
                if len(parts) < 2:
                    continue
                
                # Первая часть - это measurement + tags
                measurement_and_tags = parts[0]
                # Вторая часть - это field=value
                field_part = parts[1] if len(parts) > 1 else ''
                
                # Извлекаем field name
                if '=' in field_part:
                    field_name = field_part.split('=')[0]
                else:
                    field_name = 'value'
                
                # Формируем series key: measurement,tags,field
                if field_name:
                    series_key = f"{measurement_and_tags},{field_name}"
                else:
                    series_key = measurement_and_tags
                
                series_keys.add(series_key)
    except Exception as e:
        print(f"Ошибка при парсинге line protocol: {e}", file=sys.stderr)
    
    return series_keys


def process_backup_file(file_path):
    """Обрабатывает один backup файл"""
    all_series_keys = set()
    
    with tempfile.TemporaryDirectory() as tmpdir:
        try:
            # Распаковываем tar архив
            with tarfile.open(file_path, 'r') as tar:
                tar.extractall(tmpdir)
            
            # Находим директорию с TSM файлами
            # Структура: database/retention_policy/shard_id/*.tsm
            tsm_dirs = []
            for root, dirs, files in os.walk(tmpdir):
                tsm_files_in_dir = [f for f in files if f.endswith('.tsm')]
                if tsm_files_in_dir:
                    tsm_dirs.append(root)
            
            # Обрабатываем каждую директорию с TSM файлами
            for tsm_dir in tsm_dirs:
                output_file = os.path.join(tmpdir, 'output.lp')
                
                # Пробуем использовать influxio
                if extract_tags_with_influxio(tsm_dir, output_file):
                    if os.path.exists(output_file):
                        keys = parse_line_protocol(output_file)
                        all_series_keys.update(keys)
                        try:
                            os.unlink(output_file)
                        except:
                            pass
                else:
                    # Если influxio не сработал, пробуем базовый метод
                    print(f"  influxio не доступен, используем базовый метод...", file=sys.stderr)
                    # Базовый метод извлечения (упрощенный)
                    for root, dirs, files in os.walk(tsm_dir):
                        for file in files:
                            if file.endswith('.tsm'):
                                # Здесь можно добавить базовый парсинг TSM
                                pass
        
        except Exception as e:
            print(f"Ошибка при обработке {file_path}: {e}", file=sys.stderr)
    
    return all_series_keys


def main():
    backup_dir = '/Users/artyom/databases_influx/YarPGU_database'
    
    if not os.path.exists(backup_dir):
        print(f"Директория не найдена: {backup_dir}", file=sys.stderr)
        sys.exit(1)
    
    # Находим все backup файлы
    backup_files = []
    for file in os.listdir(backup_dir):
        file_path = os.path.join(backup_dir, file)
        if os.path.isfile(file_path) and not file.startswith('meta.'):
            try:
                with tarfile.open(file_path, 'r') as tar:
                    backup_files.append((file, file_path))
            except:
                pass
    
    backup_files.sort()
    
    print(f"Найдено backup файлов: {len(backup_files)}\n", file=sys.stderr)
    
    all_series_keys = set()
    
    # Обрабатываем каждый файл
    for i, (filename, file_path) in enumerate(backup_files, 1):
        print(f"Обработка {i}/{len(backup_files)}: {filename}...", file=sys.stderr)
        keys = process_backup_file(file_path)
        all_series_keys.update(keys)
        print(f"  Найдено уникальных тегов: {len(all_series_keys)}\n", file=sys.stderr)
    
    # Группируем по measurement
    by_measurement = defaultdict(list)
    for key in sorted(all_series_keys):
        # Парсим ключ: measurement,tag1=val1,field=val или measurement,field
        parts = key.split(',')
        if len(parts) > 0:
            measurement = parts[0]
            by_measurement[measurement].append(key)
    
    # Выводим результаты
    print(f"\n{'='*80}")
    print(f"ВСЕГО НАЙДЕНО УНИКАЛЬНЫХ ТЕГОВ: {len(all_series_keys)}")
    print(f"{'='*80}\n")
    
    if len(all_series_keys) == 0:
        print("Не удалось извлечь теги. Возможно, требуется установка influxio:")
        print("  pip install influxio")
        print("\nИли используйте упрощенный метод через show_influxdb_tags.py")
        return
    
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
