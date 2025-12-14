# influxdb-reader

Библиотека для чтения backup баз данных InfluxDB.

## Установка

```bash
# Базовая установка
pip install -e .

# С поддержкой InfluxDB (требуется для чтения TSM файлов)
pip install -e .[influxdb]
# или
pip install -r requirements-influxdb.txt
```

## Использование

### Чтение одного backup файла

```python
from influxdb_reader import InfluxDBReader

# Создаем экземпляр читателя
# Файл будет автоматически распакован во временную директорию
reader = InfluxDBReader("path/to/backup.tar")

# Получаем список всех измерений
measurements_df = reader.list_measurements()
print(measurements_df.head())

# Получаем информацию о конкретном измерении
measurement_info = reader.get_measurement_info("series_key")
print(measurement_info)

# Читаем временной ряд для серии
timeseries = reader.read_timeseries(series_key="database/measurement/tags/field")
print(timeseries.head())

# Или используем фильтры
timeseries = reader.read_timeseries(
    measurement="measurement_name",
    tags={"tag1": "value1"},
    field="field_name",
    start_time=pd.Timestamp("2023-01-01"),
    end_time=pd.Timestamp("2023-12-31")
)

# Использование с контекстным менеджером (автоматическая очистка)
with InfluxDBReader("path/to/backup.tar") as reader:
    data = reader.read_timeseries(series_key="...")
    # Временные файлы будут удалены автоматически
```

### Работа с архивами (несколько backup файлов)

Для чтения всего архива (каталога с множеством backup файлов) используется класс `InfluxDBArchiveReader`.

```python
from influxdb_reader import InfluxDBArchiveReader

# Создаем читатель архива
# Он автоматически найдет все backup файлы в указанной директории
archive_reader = InfluxDBArchiveReader("/path/to/backup/directory", recursive=True)

# Получаем список всех backup файлов
files_df = archive_reader.list_files()
print(files_df)

# Получаем список всех уникальных измерений из всех файлов архива
measurements_df = archive_reader.list_measurements()
print(measurements_df.head())

# Читаем временной ряд из всех файлов архива
timeseries = archive_reader.read_timeseries(
    series_key="database/measurement/tags/field",
    start_time=pd.Timestamp("2023-01-01"),
    end_time=pd.Timestamp("2023-12-31")
)

# Читаем несколько серий одновременно
series_data = archive_reader.read_multiple_series(
    series_keys=["series1", "series2", "series3"],
    start_time=pd.Timestamp("2023-01-01"),
    end_time=pd.Timestamp("2023-12-31")
)

# Использование с контекстным менеджером
with InfluxDBArchiveReader("/path/to/backup/directory") as archive_reader:
    data = archive_reader.read_timeseries(series_key="...")
    # Временные файлы будут удалены автоматически
```

## API

### InfluxDBReader

Основной класс для чтения одного backup файла:

- `list_measurements()` - возвращает DataFrame со списком всех измерений
- `get_measurement_info(series_key)` - возвращает информацию об измерении по ключу серии
- `read_timeseries(series_key, measurement, tags, field, start_time, end_time)` - читает временной ряд
- `read_multiple_series(series_keys, start_time, end_time)` - читает несколько серий одновременно

### InfluxDBArchiveReader

Класс для чтения архива backup файлов:

- `list_files()` - возвращает список всех найденных backup файлов
- `list_measurements(file_path=None)` - собирает и возвращает список всех уникальных измерений из всех файлов архива
- `read_timeseries(...)` - читает временной ряд из всех файлов архива
- `read_multiple_series(...)` - читает несколько серий одновременно

## Формат данных

Временные ряды возвращаются в виде DataFrame с колонками:
- `timestamp` - временная метка в формате datetime
- `value` - значение измерения
- `series_key` - полный ключ серии
- `measurement` - имя измерения
- `field` - имя поля

## Зависимости

Для работы с InfluxDB backup файлами требуется библиотека `influxio`, которая обеспечивает чтение TSM файлов. Установите её:

```bash
pip install influxio
```

Или используйте установку с дополнительными зависимостями:

```bash
pip install -e .[influxdb]
```

## Примечания

- Backup файлы InfluxDB обычно представляют собой tar архивы, содержащие TSM файлы
- При чтении архив автоматически распаковывается во временную директорию
- По умолчанию временные файлы удаляются при закрытии читателя
- Для работы с TSM файлами требуется библиотека `influxio`
