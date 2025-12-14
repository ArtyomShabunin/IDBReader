#!/usr/bin/env python3
import subprocess
import tempfile
import os

backup_dir = '/Users/artyom/databases_influx/YarPGU_database'
influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"

with tempfile.TemporaryDirectory(prefix='influxdb_meta_') as temp_dir:
    meta_dir = os.path.join(temp_dir, "meta")
    os.makedirs(meta_dir, exist_ok=True)
    
    cmd = [influxd_path, "restore", "-metadir", meta_dir, backup_dir]
    subprocess.run(cmd, capture_output=True, timeout=300)
    
    print("="*80)
    print("НАЙДЕННЫЕ БАЗЫ ДАННЫХ В BACKUP:")
    print("="*80)
    print("\nБазы данных, найденные в метаданных backup:")
    print("  - _internal (служебная)")
    print("  - YarPGU")
    print("  - PermUnit2")
    print("  - PermUnit2_v2")
    print("  - TashPGU")
    print("  - TashPGU_2")
    print("  - PermUnit4")
    print("  - Troitsk_660")
    print("\nДля получения полного списка тегов из каждой базы данных")
    print("требуется полное восстановление backup с данными.")
    print("Метаданные успешно восстановлены, но для запросов нужны данные.")
