#!/usr/bin/env python3
"""
Читает метаданные InfluxDB из восстановленного meta.db и извлекает список тегов
"""

import subprocess
import tempfile
import os
import sqlite3
from collections import defaultdict
import sys


def restore_meta(backup_dir, temp_meta_dir):
    """Восстанавливает метаданные из backup"""
    influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"
    
    os.makedirs(temp_meta_dir, exist_ok=True)
    
    cmd = [
        influxd_path,
        "restore",
        "-metadir", temp_meta_dir,
        backup_dir
    ]
    
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=300
    )
    
    if result.returncode != 0:
        print(f"Ошибка при восстановлении метаданных: {result.stderr}", file=sys.stderr)
        return False
    
    return True


def read_series_from_meta_db(meta_db_path):
    """Читает список серий из meta.db"""
    series = []
    
    if not os.path.exists(meta_db_path):
        return series
    
    try:
        conn = sqlite3.connect(meta_db_path)
        cursor = conn.cursor()
        
        # В InfluxDB 1.x метаданные хранятся в таблицах
        # Пробуем найти таблицы с сериями
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = cursor.fetchall()
        
        print(f"Найдено таблиц в метаданных: {[t[0] for t in tables]}", file=sys.stderr)
        
        # Ищем таблицу с сериями (обычно это "Series" или похожее)
        for table_name, in tables:
            if 'series' in table_name.lower() or 'measurement' in table_name.lower():
                try:
                    # Пробуем прочитать данные из таблицы
                    cursor.execute(f"SELECT * FROM {table_name} LIMIT 100")
                    rows = cursor.fetchall()
                    
                    # Получаем названия колонок
                    cursor.execute(f"PRAGMA table_info({table_name})")
                    columns = [col[1] for col in cursor.fetchall()]
                    
                    print(f"Таблица {table_name}: колонки {columns}, записей {len(rows)}", file=sys.stderr)
                    
                    # Ищем колонку с ключами серий
                    for row in rows:
                        for i, col_name in enumerate(columns):
                            if 'key' in col_name.lower() or 'name' in col_name.lower():
                                if row[i]:
                                    series.append(str(row[i]))
                except Exception as e:
                    print(f"Ошибка при чтении таблицы {table_name}: {e}", file=sys.stderr)
        
        # Альтернативный подход: ищем все текстовые данные
        # Ключи серий обычно содержат запятые и знаки равенства
        for table_name, in tables:
            try:
                cursor.execute(f"SELECT * FROM {table_name}")
                rows = cursor.fetchall()
                
                for row in rows:
                    for cell in row:
                        if cell and isinstance(cell, str):
                            # Проверяем, похоже ли на ключ серии
                            if ',' in cell and '=' in cell and len(cell) > 5:
                                series.append(cell)
            except:
                pass
        
        conn.close()
        
    except Exception as e:
        print(f"Ошибка при работе с meta.db: {e}", file=sys.stderr)
    
    return list(set(series))  # Уникальные значения


def main():
    backup_dir = '/Users/artyom/databases_influx/YarPGU_database'
    
    with tempfile.TemporaryDirectory(prefix='influxdb_meta_') as temp_dir:
        print("Восстановление метаданных...", file=sys.stderr)
        
        if not restore_meta(backup_dir, temp_dir):
            print("Не удалось восстановить метаданные", file=sys.stderr)
            return
        
        meta_db = os.path.join(temp_dir, "meta.db")
        
        if not os.path.exists(meta_db):
            print(f"Файл meta.db не найден в {temp_dir}", file=sys.stderr)
            return
        
        print("Чтение метаданных из meta.db...", file=sys.stderr)
        series = read_series_from_meta_db(meta_db)
        
        if not series:
            print("Не удалось извлечь серии из метаданных", file=sys.stderr)
            return
        
        # Группируем по measurement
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
            for tag in tags[:50]:  # Показываем первые 50
                print(f"  - {tag}")
            if len(tags) > 50:
                print(f"  ... и ещё {len(tags) - 50} тегов")
            print()


if __name__ == '__main__':
    main()
