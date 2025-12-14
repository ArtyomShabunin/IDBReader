#!/usr/bin/env python3
"""
Скрипт для восстановления backup InfluxDB и извлечения списка тегов
Использует официальные инструменты InfluxDB
"""

import subprocess
import tempfile
import os
import shutil
from pathlib import Path
import sys


def restore_backup_and_list_tags(backup_dir, temp_influxdb_dir):
    """
    Восстанавливает backup InfluxDB во временную директорию и извлекает список тегов
    """
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    influx_path = "/opt/homebrew/opt/influxdb@1/bin/influx"
    
    if not os.path.exists(influxd_path):
        print(f"Ошибка: {influxd_path} не найден", file=sys.stderr)
        return None
    
    # Создаем структуру директорий для InfluxDB
    meta_dir = os.path.join(temp_influxdb_dir, "meta")
    data_dir = os.path.join(temp_influxdb_dir, "data")
    os.makedirs(meta_dir, exist_ok=True)
    os.makedirs(data_dir, exist_ok=True)
    
    print(f"Восстановление backup из {backup_dir}...", file=sys.stderr)
    
    # Восстанавливаем метаданные
    try:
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
            print(f"Предупреждение при восстановлении метаданных: {result_meta.stderr}", file=sys.stderr)
    except Exception as e:
        print(f"Ошибка при восстановлении метаданных: {e}", file=sys.stderr)
    
    # Восстанавливаем данные
    try:
        # Для InfluxDB 1.x нужно указать database
        # Попробуем определить имя базы из структуры backup
        # Обычно это первая часть пути в backup файлах
        database_name = "YarPGU"  # Из структуры YarPGU.autogen.00007.00
        
        cmd_data = [
            influxd_path,
            "restore",
            "-database", database_name,
            "-datadir", data_dir,
            backup_dir
        ]
        
        result_data = subprocess.run(
            cmd_data,
            capture_output=True,
            text=True,
            timeout=600  # 10 минут для больших backup
        )
        
        if result_data.returncode != 0:
            print(f"Предупреждение при восстановлении данных: {result_data.stderr}", file=sys.stderr)
            # Пробуем без указания database
            cmd_data = [
                influxd_path,
                "restore",
                "-datadir", data_dir,
                backup_dir
            ]
            result_data = subprocess.run(
                cmd_data,
                capture_output=True,
                text=True,
                timeout=600
            )
    except Exception as e:
        print(f"Ошибка при восстановлении данных: {e}", file=sys.stderr)
    
    # Теперь пытаемся извлечь список тегов
    # Можно использовать influx CLI для запросов или читать метаданные напрямую
    print("Извлечение списка тегов...", file=sys.stderr)
    
    # Пробуем использовать influx CLI для запросов
    # Но для этого нужен запущенный сервер InfluxDB
    # Альтернатива: читаем метаданные напрямую
    
    return extract_tags_from_meta(meta_dir, data_dir)


def extract_tags_from_meta(meta_dir, data_dir):
    """Извлекает список тегов из метаданных InfluxDB"""
    tags = []
    
    # Метаданные InfluxDB хранятся в файлах meta.db
    # Это SQLite база данных
    meta_db = os.path.join(meta_dir, "meta.db")
    
    if os.path.exists(meta_db):
        try:
            import sqlite3
            conn = sqlite3.connect(meta_db)
            cursor = conn.cursor()
            
            # Запросы к метаданным InfluxDB
            # Структура может отличаться в зависимости от версии
            try:
                # Пробуем получить список измерений
                cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
                tables = cursor.fetchall()
                print(f"Найдено таблиц в метаданных: {len(tables)}", file=sys.stderr)
                
                # Ищем таблицы с измерениями и тегами
                for table in tables:
                    table_name = table[0]
                    if 'measurement' in table_name.lower() or 'series' in table_name.lower():
                        try:
                            cursor.execute(f"SELECT * FROM {table_name} LIMIT 10")
                            rows = cursor.fetchall()
                            print(f"Таблица {table_name}: {len(rows)} записей", file=sys.stderr)
                        except:
                            pass
            except Exception as e:
                print(f"Ошибка при чтении метаданных: {e}", file=sys.stderr)
            
            conn.close()
        except ImportError:
            print("sqlite3 не доступен", file=sys.stderr)
        except Exception as e:
            print(f"Ошибка при работе с метаданными: {e}", file=sys.stderr)
    
    # Альтернативный метод: используем influxd inspect для чтения TSM файлов
    return extract_tags_with_inspect(data_dir)


def extract_tags_with_inspect(data_dir):
    """Использует influxd inspect для извлечения информации о сериях"""
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    tags = []
    
    # Находим все TSM файлы
    tsm_files = []
    for root, dirs, files in os.walk(data_dir):
        for file in files:
            if file.endswith('.tsm'):
                tsm_files.append(os.path.join(root, file))
    
    print(f"Найдено TSM файлов: {len(tsm_files)}", file=sys.stderr)
    
    # Используем influxd inspect для каждого TSM файла
    for tsm_file in tsm_files[:5]:  # Ограничиваем для скорости
        try:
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
                timeout=60
            )
            
            if result.returncode == 0:
                lines = result.stdout.strip().split('\n')
                for line in lines:
                    if line.strip():
                        tags.append(line.strip())
        except Exception as e:
            print(f"Ошибка при инспекции {tsm_file}: {e}", file=sys.stderr)
            continue
    
    return list(set(tags))  # Уникальные теги


def main():
    backup_dir = '/Users/artyom/databases_influx/YarPGU_database'
    
    if not os.path.exists(backup_dir):
        print(f"Директория не найдена: {backup_dir}", file=sys.stderr)
        sys.exit(1)
    
    # Создаем временную директорию для восстановления
    with tempfile.TemporaryDirectory(prefix='influxdb_restore_') as temp_dir:
        print(f"Временная директория: {temp_dir}", file=sys.stderr)
        
        tags = restore_backup_and_list_tags(backup_dir, temp_dir)
        
        if tags:
            print(f"\n{'='*80}")
            print(f"НАЙДЕНО УНИКАЛЬНЫХ ТЕГОВ: {len(tags)}")
            print(f"{'='*80}\n")
            
            # Группируем по measurement
            from collections import defaultdict
            by_measurement = defaultdict(list)
            
            for tag in sorted(tags):
                # Парсим ключ серии: measurement,tag1=val1,tag2=val2 field
                parts = tag.split(',')
                if len(parts) > 0:
                    measurement = parts[0]
                    by_measurement[measurement].append(tag)
            
            print("Теги сгруппированы по измерениям (measurements):\n")
            for measurement in sorted(by_measurement.keys()):
                tag_list = by_measurement[measurement]
                print(f"{measurement} ({len(tag_list)} тегов):")
                for tag in tag_list[:20]:
                    print(f"  - {tag}")
                if len(tag_list) > 20:
                    print(f"  ... и ещё {len(tag_list) - 20} тегов")
                print()
        else:
            print("Не удалось извлечь теги", file=sys.stderr)


if __name__ == '__main__':
    main()
