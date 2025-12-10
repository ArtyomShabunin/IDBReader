# idb-reader

Библиотека для чтения IDB архивов SPPA-3000T.

## Установка

```bash
pip install -e .
```

## Использование

```python
from idb_reader import IDBReader

# Создаем экземпляр читателя
reader = IDBReader("path/to/file.IDB", language="RU")

# Получаем список всех аналоговых тегов
tags_df = reader.list_analog_tags()
print(tags_df.head())

# Получаем информацию о конкретном теге
tag_info = reader.get_tag_info("11LAB24CP001§§XQ01")
print(tag_info)

# Читаем временной ряд для тега
# По умолчанию исключаются значения с quality=0 (плохое качество)
timeseries = reader.read_analog_timeseries("11LAB24CP001§§XQ01")
print(timeseries.head())

# Если нужно получить все значения, включая плохого качества:
timeseries_all = reader.read_analog_timeseries("11LAB24CP001§§XQ01", min_quality=0)
```

## Работа с архивами (несколько файлов)

Для чтения всего архива (каталога с множеством IDB файлов) используется класс `IDBArchiveReader`.

**Сценарий использования:**
1. Указываем каталог с IDB файлами
2. Получаем список всех тегов из всех файлов архива
3. Получаем архивные данные по выбранному тегу

```python
from idb_reader import IDBArchiveReader

# 1. Создаем читатель архива
# Он автоматически найдет все .IDB файлы в указанной директории и поддиректориях
archive_reader = IDBArchiveReader("/path/to/archive", language="RU", recursive=True)

# 2. Получаем список всех уникальных тегов из всех файлов архива
tags_df = archive_reader.list_analog_tags()
print(f"Всего тегов в архиве: {len(tags_df)}")

# 3. Читаем временной ряд из всех файлов архива по выбранному тегу
# Данные автоматически объединяются и сортируются по времени
timeseries = archive_reader.read_analog_timeseries(
    "11LAB24CP001§§XQ01",
    start_date="20170501",  # опционально
    end_date="20170531",     # опционально
    min_quality=1
)

# Чтение нескольких тегов одновременно
tags_data = archive_reader.read_multiple_tags(
    ["tag1", "tag2"],
    start_date="20170501",
    end_date="20170531"
)
```

## Основные методы

### IDBReader (одиночный файл)

- `list_analog_tags()` - возвращает DataFrame со списком всех аналоговых тегов
- `get_tag_info(tag_name)` - возвращает информацию о теге по его имени
- `read_analog_timeseries(tag, min_quality=1)` - читает временной ряд для указанного аналогового тега
  - `min_quality` - минимальное значение качества данных (по умолчанию 1, чтобы исключить quality=0)

### IDBArchiveReader (архив файлов)

- `list_files()` - возвращает DataFrame со списком всех найденных IDB файлов
- `list_analog_tags(file_path=None)` - собирает и возвращает список всех уникальных тегов из всех файлов архива
  - Если указан `file_path`, возвращает теги только из этого файла
  - Если `file_path=None` (по умолчанию), собирает теги из всех файлов и возвращает уникальный список
- `read_analog_timeseries(tag, start_date=None, end_date=None, min_quality=1)` - читает временной ряд из всех файлов архива
  - `start_date` - начальная дата в формате YYYYMMDD (опционально)
  - `end_date` - конечная дата в формате YYYYMMDD (опционально)
  - `min_quality` - минимальное значение качества данных
- `read_multiple_tags(tags, start_date=None, end_date=None, min_quality=1)` - читает несколько тегов одновременно

## Формат данных

IDB файлы содержат данные за один день. Временные ряды возвращаются в виде DataFrame с колонками:
- `time_raw` - время в миллисекундах
- `value` - значение тега
- `quality` - качество данных
- `timestamp` - временная метка в формате datetime
