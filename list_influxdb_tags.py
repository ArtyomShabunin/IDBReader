#!/usr/bin/env python3
"""
Скрипт для извлечения списка тегов из backup базы данных InfluxDB
"""

import tarfile
import tempfile
import os
import struct
from pathlib import Path
from collections import defaultdict
import sys


def read_tsm_index(tsm_file):
    """
    Читает индекс из TSM файла и извлекает ключи серий
    TSM формат:
    - Header: 8 bytes (magic + version)
    - Blocks: данные
    - Index: в конце файла
    - Footer: 8 bytes (offset to index)
    """
    series_keys = set()
    
    try:
        with open(tsm_file, 'rb') as f:
            # Читаем footer (последние 8 байт)
            f.seek(-8, 2)
            footer = f.read(8)
            index_offset = struct.unpack('<Q', footer)[0]
            
            if index_offset == 0 or index_offset >= os.path.getsize(tsm_file):
                return series_keys
            
            # Переходим к индексу
            f.seek(index_offset)
            
            # Читаем количество ключей в индексе
            key_count = struct.unpack('<I', f.read(4))[0]
            
            for _ in range(key_count):
                # Читаем длину ключа
                key_len = struct.unpack('<H', f.read(2))[0]
                if key_len == 0:
                    break
                
                # Читаем ключ (measurement,tags,field)
                key_bytes = f.read(key_len)
                try:
                    key = key_bytes.decode('utf-8')
                    series_keys.add(key)
                except:
                    pass
                
                # Пропускаем остальные данные записи индекса
                # (block type, block count, и т.д.)
                # Для упрощения просто пропускаем фиксированное количество байт
                # В реальности нужно читать все блоки
                try:
                    block_count = struct.unpack('<H', f.read(2))[0]
                    # Пропускаем данные блоков
                    for _ in range(block_count):
                        f.read(8)  # min time
                        f.read(8)  # max time
                        f.read(8)  # offset
                        f.read(4)  # size
                except:
                    break
                    
    except Exception as e:
        # Если не удалось прочитать индекс, пробуем другой метод
        pass
    
    return series_keys


def extract_series_keys_from_tsm_basic(tsm_file):
    """
    Базовое извлечение ключей серий из TSM файла
    Читает сырые данные и ищет паттерны ключей
    """
    series_keys = set()
    
    try:
        with open(tsm_file, 'rb') as f:
            data = f.read()
        
        # Ищем паттерны, похожие на ключи серий
        # Ключи обычно содержат measurement, теги и поля
        # Формат: measurement,tag1=value1,tag2=value2 field
        
        # Простой поиск по байтам - ищем последовательности печатных символов
        # Это не идеально, но может помочь найти некоторые ключи
        i = 0
        while i < len(data) - 10:
            # Ищем начало потенциального ключа (буква или цифра)
            if 32 <= data[i] <= 126:  # печатные символы
                start = i
                # Читаем до конца строки или до непечатного символа
                while i < len(data) and 32 <= data[i] <= 126:
                    i += 1
                key_bytes = data[start:i]
                try:
                    key = key_bytes.decode('utf-8', errors='ignore')
                    # Проверяем, похож ли на ключ серии
                    if ',' in key and '=' in key and len(key) > 10:
                        # Ограничиваем длину ключа
                        if len(key) < 500:
                            series_keys.add(key[:500])
                except:
                    pass
            i += 1
    except Exception as e:
        print(f"Ошибка при чтении {tsm_file}: {e}", file=sys.stderr)
    
    return series_keys


def process_backup_file(tar_path):
    """Обрабатывает один backup файл и извлекает теги"""
    all_series_keys = set()
    
    with tempfile.TemporaryDirectory() as tmpdir:
        # Распаковываем tar архив
        with tarfile.open(tar_path, 'r') as tar:
            tar.extractall(tmpdir)
        
        # Находим все TSM файлы
        tsm_files = []
        for root, dirs, files in os.walk(tmpdir):
            for file in files:
                if file.endswith('.tsm'):
                    tsm_files.append(os.path.join(root, file))
        
        print(f"  Найдено TSM файлов: {len(tsm_files)}", file=sys.stderr)
        
        # Обрабатываем каждый TSM файл
        for tsm_file in tsm_files:
            # Пробуем прочитать индекс
            keys = read_tsm_index(tsm_file)
            if not keys:
                # Если не получилось, пробуем базовый метод
                keys = extract_series_keys_from_tsm_basic(tsm_file)
            all_series_keys.update(keys)
    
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
            # Проверяем, является ли tar архивом
            try:
                with tarfile.open(file_path, 'r') as tar:
                    backup_files.append(file_path)
            except:
                pass
    
    backup_files.sort()
    print(f"Найдено backup файлов: {len(backup_files)}", file=sys.stderr)
    
    all_series_keys = set()
    
    # Обрабатываем каждый backup файл
    for i, backup_file in enumerate(backup_files, 1):
        print(f"Обработка файла {i}/{len(backup_files)}: {os.path.basename(backup_file)}", file=sys.stderr)
        keys = process_backup_file(backup_file)
        all_series_keys.update(keys)
        print(f"  Найдено уникальных тегов: {len(all_series_keys)}", file=sys.stderr)
    
    # Выводим результаты
    print(f"\nВсего найдено уникальных тегов: {len(all_series_keys)}\n")
    
    # Сортируем и выводим
    sorted_keys = sorted(all_series_keys)
    
    # Группируем по measurement
    by_measurement = defaultdict(list)
    for key in sorted_keys:
        # Парсим ключ: measurement,tag1=val1,field=val
        parts = key.split(',', 1)
        if len(parts) > 0:
            measurement = parts[0]
            by_measurement[measurement].append(key)
    
    print("Теги сгруппированы по измерениям (measurements):\n")
    for measurement in sorted(by_measurement.keys()):
        keys = by_measurement[measurement]
        print(f"{measurement} ({len(keys)} тегов):")
        for key in keys[:10]:  # Показываем первые 10
            print(f"  - {key}")
        if len(keys) > 10:
            print(f"  ... и ещё {len(keys) - 10} тегов")
        print()


if __name__ == '__main__':
    main()
