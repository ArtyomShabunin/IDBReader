"""
Основной класс для чтения IDB архивов SPPA-3000T
"""

import struct
import zlib
from typing import Dict, List, Optional
import os
import pandas as pd
from datetime import datetime

from .models import SigMap
from .utils import read_u32_le, read_i32_le, read_f32_le


class IDBReader:
    """
    Чтение IDB-архива SPPA-3000T (один день):
    - парсит заголовок (первые 180 байт)
    - читает SigMap (M/N)
    - читает таблицу имён тегов (P/Q)
    - читает таблицу единиц измерения (R/S)
    - читает таблицу описаний (T/U) для указанного языка
    - читает 64-байтные конфиги аналоговых тегов
    """

    def __init__(self, path: str, language: str = "RU"):
        self.path = path
        self.language_req = language.upper()

        with open(path, "rb") as f:
            self.data = f.read()
        self.size = len(self.data)

        # смещения/размеры таблиц
        self.M = self.N = None   # SigMap
        self.P = self.Q = None   # tag names
        self.R = self.S = None   # engunits
        self.T = [0] * 4         # desc blocks offsets
        self.U = [0] * 4         # desc blocks sizes

        # карты
        self.sigmap: Dict[int, SigMap] = {}
        self.tag_id_to_name: Dict[int, str] = {}
        self.name_to_tag_id: Dict[str, int] = {}
        self.engunit_map: Dict[int, str] = {}
        self.desc_map: Dict[int, str] = {}
        self.analog_meta: Dict[str, dict] = {}

        # языки
        self.ae = {}      # код -> индекс (например "RU" -> 0/1/...)
        self.aw: List[Optional[str]] = [None] * 4

        # читаем заголовок и таблицы
        self._parse_header()
        self._load_sigmap()
        self._load_tag_names()
        self._load_engunits()
        self._load_descriptions()
        self._load_analog_configs()

    # ---------- заголовок (первые 180 байт) ----------

    def _parse_header(self):
        hdr = self.data[:180]
        self._hdr = hdr
        self._hp = 0

        def i_byte() -> int:
            b = self._hdr[self._hp]
            self._hp += 1
            return b

        def f_int() -> int:
            b0 = i_byte()
            b1 = i_byte()
            b2 = i_byte()
            b3 = i_byte()
            return (b3 << 24) | (b2 << 16) | (b1 << 8) | b0

        def h_long() -> int:
            v = 0
            for shift in range(0, 64, 8):
                v |= (i_byte() & 0xFF) << shift
            return v

        # первые 4 байта: версия/OS/подверсия (нам сейчас не критично)
        i_byte()
        _al = i_byte()
        _am = i_byte()
        _an = i_byte()

        # три int, два long, ещё один int – пропускаем
        f_int(); f_int(); f_int()
        h_long(); h_long()
        f_int()

        # два int – пропускаем
        f_int(); f_int()

        # M, N, O
        self.M = f_int()
        self.N = f_int()
        _O = f_int()

        # четыре int – пропускаем
        f_int(); f_int(); f_int(); f_int()

        # P, Q, R, S
        self.P = f_int()
        self.Q = f_int()
        self.R = f_int()
        self.S = f_int()

        # языки (4 слова по 4 байта)
        self.ae = {}
        for lang_index in range(4):
            _ = i_byte()
            _ = i_byte()
            c1 = chr(i_byte() & 0xFF)
            c2 = chr(i_byte() & 0xFF)
            s = c2 + c1  # разворот, как в Java
            if s and ord(s[0]) >= 97:  # 'a'
                self.ae[s.upper()] = lang_index

        # список языков по индексам
        self.aw = [None] * 4
        for code, idx in self.ae.items():
            if 0 <= idx < 4:
                self.aw[idx] = code

        # таблицы описаний
        for idx in range(4):
            self.T[idx] = f_int()
        for idx in range(4):
            self.U[idx] = f_int()

        # ещё несколько служебных int – пропускаем
        f_int(); f_int(); f_int(); f_int(); f_int()

        # --- читаем магическое число ---
        self.magic_number = f_int()

        # --- читаем UTC offset (в минутах) ---
        self.utc_offset = f_int()  # как в Java поле "at"

        # --- читаем offset/size инженерного лога (V, W) ---
        self.V = f_int()
        self.W = f_int()

        # --- пропускаем два int ---
        f_int()
        f_int()

        # теперь вычисляем start_time из имени файла
        # формат имени: ...YYYYMMDD.IDB
        base = os.path.basename(self.path)
        date_str = ""

        # ищем 8 цифр подряд
        for i in range(len(base) - 7):
            chunk = base[i:i+8]
            if chunk.isdigit():
                date_str = chunk
                break

        if date_str:
            dt = datetime.strptime(date_str, "%Y%m%d")
        else:
            # fallback
            dt = datetime(1970, 1, 1)

        # время начала суток (UTC-local, как в Java "au")
        self.start_time = int(dt.timestamp() * 1000)

        # корректировка UTC offset (Java: au -= at*60000)
        self.start_time -= self.utc_offset * 60000

        # конец суток (24 часа)
        self.end_time = self.start_time + 24 * 3600 * 1000

    # ---------- SigMap (M/N) ----------

    def _load_sigmap(self):
        pos = self.M
        end = self.M + self.N
        self.sigmap = {}
    
        while pos + 12 <= end:
            tag_id = read_i32_le(self.data, pos)      # 1-е слово: tag_id
            count  = read_i32_le(self.data, pos + 4)  # 2-е слово: число записей
            offset = read_i32_le(self.data, pos + 8)  # 3-е слово: смещение блока
    
            pos += 12
    
            sm = SigMap(tag_id=tag_id, offset=offset, count=count)
            if tag_id not in self.sigmap:
                self.sigmap[tag_id] = sm

    # ---------- таблица имён тегов (P/Q, zlib, 260 байт/запись) ----------

    def _load_tag_names(self):
        cmp_block = self.data[self.P : self.P + self.Q]
        raw = zlib.decompress(cmp_block)
    
        self.tag_id_to_name = {}
        self.name_to_tag_id = {}
    
        rec_size = 260
        pos = 0
        total = len(raw)
    
        while pos + rec_size <= total:
            tag_id = read_u32_le(raw, pos)
    
            s_bytes = raw[pos + 4 : pos + 4 + 256]
    
            # корректная декодировка CP1251
            s = bytes(s_bytes).decode("cp1251", errors="ignore")
    
            # Фикс неверных сочетаний
            s = s.replace("В§", "§")
            s = s.replace("¦", "§")
    
            # убираем управляющие
            name = "".join(ch for ch in s if ord(ch) >= 32).rstrip("\x00").strip()
    
            if name:
                self.tag_id_to_name[tag_id] = name
                self.name_to_tag_id[name] = tag_id
    
            pos += rec_size

    # ---------- таблица единиц измерения (R/S, zlib, 68 байт/запись) ----------

    def _load_engunits(self):
        cmp_block = self.data[self.R : self.R + self.S]
        raw = zlib.decompress(cmp_block)

        self.engunit_map = {}
        rec_size = 68
        pos = 0
        total = len(raw)

        while pos + rec_size <= total:
            uid = read_i32_le(raw, pos)
            s_bytes = raw[pos + 4 : pos + 4 + 64]
            
            # Пробуем разные кодировки, начиная с UTF-8
            # Проблема "РњРџР°" возникает когда UTF-8 читается как cp1251
            # Поэтому пробуем UTF-8 первым
            s = None
            for encoding in ["utf-8", "cp1251", "latin1"]:
                try:
                    decoded = s_bytes.decode(encoding, errors="ignore")
                    # Если получили cp1251 и там много "Р" (признак неправильного чтения UTF-8), пробуем UTF-8
                    if encoding == "cp1251" and decoded:
                        # Проверяем на типичные кракозябры UTF-8->cp1251
                        if "Р" in decoded and decoded.count("Р") > 1:
                            try:
                                utf8_decoded = s_bytes.decode("utf-8", errors="ignore")
                                # Если UTF-8 дает разумный результат (меньше кракозябр), используем его
                                if utf8_decoded and utf8_decoded.count("Р") < decoded.count("Р"):
                                    s = utf8_decoded
                                    break
                            except:
                                pass
                    s = decoded
                    break
                except Exception:
                    continue
            
            if s is None:
                s = s_bytes.decode("latin1", errors="ignore")

            cleaned = []
            for ch in s:
                if ord(ch) <= 0:
                    continue
                cleaned.append(ch)
            text = "".join(cleaned).rstrip("\x00").strip()

            if text:
                self.engunit_map[uid] = text

            pos += rec_size

    # ---------- выбор языка описаний ----------

    def _choose_language_index(self) -> int:
        if not self.aw:
            return 0
        req = self.language_req
        for idx, code in enumerate(self.aw):
            if code and code.upper() == req:
                return idx
        return 0

    # ---------- таблица описаний (T/U, zlib, 260 байт/запись, UTF-8) ----------

    def _load_descriptions(self):
        lang_idx = self._choose_language_index()
        offset = self.T[lang_idx]
        size = self.U[lang_idx]

        self.desc_map = {}
        if offset <= 0 or size <= 0:
            return

        cmp_block = self.data[offset : offset + size]
        raw = zlib.decompress(cmp_block)

        rec_size = 260
        pos = 0
        total = len(raw)

        while pos + rec_size <= total:
            desc_id = read_i32_le(raw, pos)
            s_bytes = raw[pos + 4 : pos + 4 + 256]

            # описания в этом архиве оказались UTF-8
            try:
                text = s_bytes.decode("utf-8").rstrip("\x00").strip()
            except Exception:
                text = s_bytes.decode("cp1251", errors="ignore").rstrip("\x00").strip()

            text = "".join(ch for ch in text if ord(ch) > 0x14)

            if text:
                self.desc_map[desc_id] = text

            pos += rec_size

    # ---------- 64-байтный конфиг аналогового тега ----------

    def _read_analog_config_block(self, sigmap: SigMap) -> Optional[dict]:
        pos = sigmap.offset
        block = self.data[pos : pos + 64]
        if len(block) < 64:
            return None

        p = 0

        def i_b():
            nonlocal p
            b = block[p]
            p += 1
            return b

        def f_int():
            b0 = i_b()
            b1 = i_b()
            b2 = i_b()
            b3 = i_b()
            return (b3 << 24) | (b2 << 16) | (b1 << 8) | b0

        def g_float():
            b0 = i_b()
            b1 = i_b()
            b2 = i_b()
            b3 = i_b()
            v = (b3 << 24) | (b2 << 16) | (b1 << 8) | b0
            return struct.unpack("<f", struct.pack("<I", v))[0]

        i_b()
        i_b()
        disp_fmt = i_b()
        i_b()
        _ = f_int()
        desc_id = f_int()
        unit_id = f_int()
        f_min = g_float()
        _ = f_int()
        f_max = g_float()

        return {
            "desc_id": desc_id,
            "unit_id": unit_id,
            "disp_fmt": disp_fmt,
            "min": f_min,
            "max": f_max,
        }

    # ---------- тип тега по tag_id ----------

    @staticmethod
    def _tag_type_from_id(tag_id: int) -> int:
        return (tag_id >> 20) & 0xF

    # ---------- сбор аналоговых метаданных ----------

    def _load_analog_configs(self):
        self.analog_meta = {}

        for tag_id, sm in self.sigmap.items():
            t = self._tag_type_from_id(tag_id)
            # типы 9/11 условно считаем аналоговыми (так у тебя было раньше)
            if t not in (9, 11):
                continue

            name = self.tag_id_to_name.get(tag_id)
            if not name:
                continue

            cfg = self._read_analog_config_block(sm)
            if not cfg:
                continue

            desc_id = cfg["desc_id"]
            unit_id = cfg["unit_id"]
            desc = self.desc_map.get(desc_id, "")
            unit = self.engunit_map.get(unit_id, "")

            self.analog_meta[name] = {
                "tag_id": tag_id,
                "sigmap": sm,
                "desc_id": desc_id,
                "unit_id": unit_id,
                "description": desc,
                "engunit": unit,
                "min": cfg["min"],
                "max": cfg["max"],
            }

    # ---------- удобные методы ----------

    def list_analog_tags(self) -> pd.DataFrame:
        """Возвращает DataFrame со списком всех аналоговых тегов"""
        rows = []
        for name, meta in sorted(self.analog_meta.items()):
            rows.append(
                {
                    "tag": name,
                    "tag_id": meta["tag_id"],
                    "description": meta["description"],
                    "engunit": meta["engunit"],
                    "min": meta["min"],
                    "max": meta["max"],
                }
            )
        return pd.DataFrame(rows)

    def get_tag_info(self, tag_name: str) -> Optional[dict]:
        """Возвращает информацию о теге по его имени"""
        return self.analog_meta.get(tag_name)

    def read_analog_timeseries(self, tag: str, min_quality: int = 1) -> pd.DataFrame:
        """
        Читает временной ряд для указанного аналогового тега
        
        Args:
            tag: Имя тега
            min_quality: Минимальное значение качества данных (по умолчанию 1, чтобы исключить quality=0)
        
        Returns:
            DataFrame с колонками: time_raw, value, quality, timestamp
        """
        meta = self.analog_meta.get(tag)
        if meta is None:
            raise KeyError(f"Tag not found: {tag}")
    
        sm: SigMap = meta["sigmap"]
        n_samples = sm.count
        offset = sm.offset
    
        # сколько байт надо прочитать: 64 (config) + n * 8 (value+time/quality)
        block_size = 64 + n_samples * 8
        block = self.data[offset : offset + block_size]
    
        if len(block) < 64:
            raise ValueError("Not enough data for analog block")
    
        # как в AccessImpl: сначала пропускаем 64 байта конфига
        p = 64
    
        def next_int() -> int:
            nonlocal p
            if p + 4 > len(block):
                raise EOFError("Unexpected end of analog block")
            b0 = block[p]
            b1 = block[p + 1]
            b2 = block[p + 2]
            b3 = block[p + 3]
            p += 4
            # как в Java: arr[3]<<24 | arr[2]<<16 | arr[1]<<8 | arr[0]
            return (b3 << 24) | (b2 << 16) | (b1 << 8) | b0
    
        def next_float() -> float:
            bits = next_int()
            return struct.unpack("<f", struct.pack("<I", bits))[0]
    
        rows = []
        last_l2 = -1
    
        for i in range(n_samples):
            if p + 8 > len(block):
                break
    
            val = next_float()
            n9 = next_int()
    
            l2 = n9 & 0xFFFFFF          # 24 бита – время (0.1 s)
            q = (n9 >> 24) & 0xFF       # верхний байт – качество
    
            # Фильтрация по качеству данных (quality=0 обычно означает плохое качество)
            if q < min_quality:
                continue
    
            # проверки как в Java (можно смягчить, но логика такая)
            if l2 < last_l2:
                # время "пошло назад" – в Java на это ругаются и считают ошибкой
                continue
            if l2 >= 864000:           # 8640000/10, если шаги по 0.1s, но в Java 8640000
                # > суток – тоже ошибка/игнор
                continue
            if l2 == last_l2:
                # дубликат таймстемпа – в Java просто предупреждение
                continue
    
            last_l2 = l2
    
            # переводим в миллисекунды и прибавляем start_time
            # self.start_time – это au из Java (начало суток UTC-скорректированное)
            t_ms = self.start_time + l2 * 10
            ts = pd.to_datetime(t_ms, unit="ms", utc=True).tz_convert(None)
    
            rows.append((t_ms, val, q, ts))
    
        df = pd.DataFrame(rows, columns=["time_raw", "value", "quality", "timestamp"])
        return df
