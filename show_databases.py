#!/usr/bin/env python3
import subprocess
import tempfile
import os

backup_dir = '/Users/artyom/databases_influx/CheGRES_database/data'
influxd_path = "/opt/homebrew/opt/influxdb@1/bin/influxd"

with tempfile.TemporaryDirectory(prefix='influxdb_meta_') as temp_dir:
    meta_dir = os.path.join(temp_dir, "meta")
    os.makedirs(meta_dir, exist_ok=True)
    
    cmd = [influxd_path, "restore", "-metadir", meta_dir, backup_dir]
    subprocess.run(cmd, capture_output=True, timeout=300)
    
