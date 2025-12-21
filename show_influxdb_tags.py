#!/usr/bin/env python3
"""
Упрощенный скрипт для показа тегов из backup InfluxDB
Использует поиск в сырых данных TSM файлов
"""

import tarfile
import tempfile
import os
import re
from collections import defaultdict
import sys


def extract_tags_from_tsm(tsm_file):
    """Извлекает теги из TSM файла через поиск в сырых данных"""
    tags = set()
    
    try:
        with open(tsm_file, 'rb') as f:
            # Читаем файл частями для экономии памяти
            chunk_size = 1024 * 1024  # 1MB
            data = b''
            
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                data += chunk
                
                # Ищем паттерны, похожие на ключи серий
                # Ключи обычно содержат measurement, теги и поля
                # Формат: measurement,tag1=value1,tag2=value2 field=value
                
                # Ищем последовательности печатных символов с запятыми и знаками равенства
                # Это простой эвристический подход
                text = chunk.decode('utf-8', errors='ignore')
                
                # Ищем паттерны вида: слово,слово=слово,слово=слово слово=число
                # Это упрощенный паттерн для ключей серий
                patterns = [
                    r'([a-zA-Z_][a-zA-Z0-9_]*),([a-zA-Z0-9_]+=[^,\s]+(?:,[a-zA-Z0-9_]+=[^,\s]+)*)\s+([a-zA-Z0-9_]+)=',  # measurement,tags field=
                    r'([a-zA-Z_][a-zA-Z0-9_]*)\s+([a-zA-Z0-9_]+)=',  # measurement field=
                ]
                
                for pattern in patterns:
                    matches = re.finditer(pattern, text)
                    for match in matches:
                        key_part = match.group(0)
                        if len(key_part) < 200 and ',' in key_part:
                            tags.add(key_part.split()[0] if ' ' in key_part else key_part)
    except Exception as e:
        print(f"Ошибка при чтении {tsm_file}: {e}", file=sys.stderr)
    
    return tags


def process_backup_directory(backup_dir):
    """Обрабатывает все backup файлы в директории"""
    all_tags = set()
    backup_files = []
    
    # Находим все backup файлы (tar архивы)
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
    
    # Обрабатываем каждый файл
    for i, (filename, file_path) in enumerate(backup_files, 1):
        print(f"Обработка {i}/{len(backup_files)}: {filename}...", file=sys.stderr)
        
        with tempfile.TemporaryDirectory() as tmpdir:
            try:
                # Распаковываем
                with tarfile.open(file_path, 'r') as tar:
                    tar.extractall(tmpdir)
                
                # Находим TSM файлы
                tsm_files = []
                for root, dirs, files in os.walk(tmpdir):
                    for file in files:
                        if file.endswith('.tsm'):
                            tsm_files.append(os.path.join(root, file))
                
                # Обрабатываем каждый TSM файл
                for tsm_file in tsm_files:
                    tags = extract_tags_from_tsm(tsm_file)
                    all_tags.update(tags)
                    print(f"  Найдено тегов в {os.path.basename(tsm_file)}: {len(tags)}", file=sys.stderr)
            
            except Exception as e:
                print(f"  Ошибка при обработке {filename}: {e}", file=sys.stderr)
                continue
        
        print(f"  Всего уникальных тегов: {len(all_tags)}\n", file=sys.stderr)
    
    return all_tags


def main():
    backup_dir = '/Users/artyom/databases_influx/CheGRES_database/data'
    
    if not os.path.exists(backup_dir):
        print(f"Директория не найдена: {backup_dir}", file=sys.stderr)
        sys.exit(1)
    
    print("Извлечение тегов из backup файлов InfluxDB...\n", file=sys.stderr)
    all_tags = process_backup_directory(backup_dir)
    
    # Группируем по measurement (первая часть до запятой)
    by_measurement = defaultdict(set)
    for tag in all_tags:
        if ',' in tag:
            measurement = tag.split(',')[0]
            by_measurement[measurement].add(tag)
        else:
            by_measurement['unknown'].add(tag)
    
    # Выводим результаты
    print(f"\n{'='*80}")
    print(f"ВСЕГО НАЙДЕНО УНИКАЛЬНЫХ ТЕГОВ: {len(all_tags)}")
    print(f"{'='*80}\n")
    
    print("Теги сгруппированы по измерениям (measurements):\n")
    
    for measurement in sorted(by_measurement.keys()):
        tags = sorted(by_measurement[measurement])
        print(f"{measurement} ({len(tags)} тегов):")
        for tag in tags[:20]:  # Показываем первые 20
            print(f"  - {tag}")
        if len(tags) > 20:
            print(f"  ... и ещё {len(tags) - 20} тегов")
        print()


if __name__ == '__main__':
    main()
