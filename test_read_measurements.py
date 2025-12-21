#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Скрипт для чтения списка measurements из backup базы данных InfluxDB"""

import sys
from influxdb_reader import InfluxDBReader

def main():
    backup_path = "/Users/artyom/databases_influx/CheGRES_database/data"
    # Используем временную директорию рядом с backup для экономии места
    temp_dir = "/Users/artyom/databases_influx/temp_restore"
    
    print("Инициализация InfluxDBReader...")
    print("Это может занять некоторое время (восстановление backup)...")
    print(f"Временная директория: {temp_dir}")
    
    try:
        # База данных будет определена автоматически из метаданных backup
        reader = InfluxDBReader(backup_path, database=None, temp_dir=temp_dir)
        print(f"✅ База данных: {reader.database}")
        print()
        
        print("Загрузка списка measurements...")
        measurements = reader.list_measurements()
        
        print(f"\nВсего измерений в базе данных: {len(measurements)}")
        print("\nСписок измерений:")
        print("=" * 80)
        
        if len(measurements) > 0:
            print(measurements.to_string())
        else:
            print("Измерения не найдены.")
            print("\nПопробуем загрузить через SHOW SERIES...")
            series = reader.list_series()
            print(f"Всего серий (series): {len(series)}")
            if len(series) > 0:
                print("\nПервые 10 серий:")
                print(series.head(10).to_string())
        
        print("=" * 80)
        
        # Закрываем читатель
        reader.close()
        print("\n✅ Читатель закрыт, ресурсы освобождены")
        
    except Exception as e:
        print(f"❌ Ошибка: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    main()
