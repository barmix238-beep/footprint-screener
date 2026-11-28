#!/usr/bin/env python3
"""
Footprint-скринер для Binance Futures и Hyperliquid.

Берёт публичный поток сделок (ключи НЕ нужны), строит footprint-свечи
(Bid x Ask по ценовым уровням) и ищет сигналы:
  - стек дисбалансов (3+ уровня подряд, диагональное сравнение)
  - поглощение (большой объём и дельта, а цена не идёт)
  - дивергенция дельты (новый экстремум цены без подтверждения накопленной дельтой)
  - незавершённый аукцион на максимуме / минимуме свечи
  - всплеск объёма

Скрипт только показывает сигналы и ничего не торгует.
Запуск:  python footprint_screener.py
Проверка логики без сети:  python footprint_screener.py --selftest
"""
import argparse
import asyncio
import csv
import json
import math
import os
import re
import shutil
import sys
import time
import urllib.request
from collections import deque

try:
    import websockets
except ImportError:
    print("Нужна библиотека websockets:  pip install websockets")
    sys.exit(1)

# ---------------------------------------------------------------- конфиг

DEFAULTS = dict(
    tf=60,            # длина свечи, секунд
    top=30,           # сколько самых ликвидных монет на каждой бирже
    ratio=3.0,        # порог дисбаланса (3.0 = 300%)
    stack=3,          # минимум уровней в стеке
    step_pct=0.0002,  # шаг уровня footprint в долях цены (0.0002 = 0.02%)
    min_frac=0.03,    # уровень должен быть не меньше 3% объёма свечи
    min_usd=500.0,    # и не меньше этой суммы в USD
    min_bar_usd=5000.0,  # свечи с объёмом меньше этого игнорируются (шум)
    absorb_vol=2.0,   # объём свечи в N раз выше среднего
    absorb_delta=0.20,# |дельта| не меньше 20% объёма свечи
    absorb_prog=0.25, # цена прошла не более 25% диапазона в сторону дельты
    spike_mult=3.0,   # всплеск объёма: во сколько раз выше среднего
    diverg_lb=10,     # окно дивергенции, свечей
    warm=5,           # сколько свечей нужно для средних значений
    keep=300,         # сколько секунд держать сигнал в таблице
    eval_sec=300,     # через сколько секунд проверять, прав ли был вердикт
    min_score=3,      # минимальный вес сигналов в одну сторону для вердикта
    min_n=20,         # сколько проверенных случаев нужно, чтобы показать процент точности
    min_vol24=50_000_000,  # монеты с суточным оборотом меньше этого не участвуют: в тонких монетах сигналы шумные и торговать нельзя
)

FEE = 0.08                 # % за круг (вход + выход рыночными ордерами)
EV_HORIZONS = (900, 3600)  # через сколько секунд проверять каждый отдельный сигнал: 15 и 60 минут
EV_TYPES = ("stack", "absorb", "diverg", "spike")

WEIGHTS = {"stack": 3, "absorb": 3, "diverg": 2, "unfin": 1, "spike": 1}

GREEN, RED, YEL, DIM, RST, BOLD = "\033[92m", "\033[91m", "\033[93m", "\033[2m", "\033[0m", "\033[1m"


# ---------------------------------------------------------------- данные


class Bar:
    __slots__ = ("t0", "o", "h", "l", "c", "bid", "ask", "lv")

    def __init__(self, t0, p):
        self.t0 = t0
        self.o = self.h = self.l = self.c = p
        self.bid = 0.0   # рыночные продажи, USD
        self.ask = 0.0   # рыночные покупки, USD
        self.lv = {}     # индекс уровня -> [bid, ask]

    def add(self, p, idx, usd, buy):
        if p > self.h:
            self.h = p
        if p < self.l:
            self.l = p
        self.c = p
        cell = self.lv.get(idx)
        if cell is None:
            cell = self.lv[idx] = [0.0, 0.0]
        if buy:
            self.ask += usd
            cell[1] += usd
        else:
            self.bid += usd
            cell[0] += usd

    @property
    def vol(self):
        return self.bid + self.ask

    @property
    def delta(self):
        return self.ask - self.bid


class Sym:
    def __init__(self, exch, name):
        self.exch = exch
        self.name = name
        self.step = None
        self.cur = None
        self.hist = deque(maxlen=60)
        self.events = deque(maxlen=60)
        self.seen = set()
        self.last_px = None
        self.trades = 0
        self.vol24 = None     # оборот за сутки, $ (если известен): монеты с малым оборотом не участвуют
        self.funding = None   # ставка фандинга, % за 8 часов
        self.oi_hist = deque(maxlen=400)   # (время, открытый интерес в $)


def base_of(name):
    """Базовая монета: BTCUSDT (Binance) и BTC (Hyperliquid) дают BTC, 1000PEPEUSDT и kPEPE дают PEPE."""
    n = name
    if n.endswith("USDT") or n.endswith("USDC"):
        n = n[:-4]
    n = re.sub(r"^(1000000|1000)", "", n)
    if len(n) > 1 and n[0] == "k" and n[1].isupper():
        n = n[1:]
    return n.upper()


def nice_step(x):
    if x <= 0:
        return 1e-8
    e = math.floor(math.log10(x))
    m = x / 10 ** e
    for k in (1, 2, 5, 10):
        if m <= k:
            return k * 10 ** e
    return 10 ** (e + 1)


# ---------------------------------------------------------------- сигналы


def longest_run(ids, min_len):
    if not ids:
        return None
    ids = sorted(ids)
    best = None
    start = prev = ids[0]
    for i in ids[1:] + [None]:
        if i is not None and i == prev + 1:
            prev = i
            continue
        n = prev - start + 1
        if n >= min_len and (best is None or n > best[0]):
            best = (n, start, prev)
        if i is not None:
            start = prev = i
    return best


def find_stacks(bar, cfg):
    """Возвращает (покупки, продажи): каждое None или (длина, нижний_idx, верхний_idx)."""
    if not bar.lv:
        return None, None
    minv = max(cfg["min_usd"], bar.vol * cfg["min_frac"])
    lv = bar.lv
    buy, sell = [], []
    for i, (b, a) in lv.items():
        lo = lv.get(i - 1)
        hi = lv.get(i + 1)
        bid_below = lo[0] if lo else 0.0
        ask_above = hi[1] if hi else 0.0
        # диагональ: Ask на уровне против Bid на уровне ниже
        if a >= minv and a >= cfg["ratio"] * bid_below:
            buy.append(i)
        # Bid на уровне против Ask на уровне выше
        if b >= minv and b >= cfg["ratio"] * ask_above:
            sell.append(i)
    return longest_run(buy, cfg["stack"]), longest_run(sell, cfg["stack"])


def avg(vals):
    vals = list(vals)
    return sum(vals) / len(vals) if vals else 0.0


def analyze_forming(bar, hist, sym, cfg):
    out = []
    av = avg(b.vol for b in list(hist)[-20:])
    if len(hist) < cfg["warm"] or bar.vol < max(cfg["min_bar_usd"], 0.5 * av):
        return out
    out += stack_events(bar, sym, cfg)
    if av > 0 and bar.vol >= cfg["spike_mult"] * av:
        d = 1 if bar.delta > 0 else -1
        out.append(("spike", d, f"Всплеск объёма x{bar.vol / av:.1f}", 1))
    return out


def stack_events(bar, sym, cfg):
    out = []
    buy, sell = find_stacks(bar, cfg)
    st = sym.step or 1.0
    if buy:
        n, lo, hi = buy
        out.append(("stack", 1, f"Стек покупок x{n} ({lo * st:g}-{hi * st:g})", 2 + n - cfg["stack"]))
    if sell:
        n, lo, hi = sell
        out.append(("stack", -1, f"Стек продаж x{n} ({lo * st:g}-{hi * st:g})", 2 + n - cfg["stack"]))
    return out


def analyze_closed(bar, hist, sym, cfg):
    out = []
    hist = list(hist)
    if len(hist) < cfg["warm"]:
        return out
    av = avg(b.vol for b in hist[-20:])
    ar = avg((b.h - b.l) for b in hist[-20:])
    vol = bar.vol
    if vol < cfg["min_bar_usd"]:
        return out
    out += stack_events(bar, sym, cfg)
    st = sym.step or 1.0

    # поглощение
    rng = bar.h - bar.l
    if av > 0 and vol >= cfg["absorb_vol"] * av and abs(bar.delta) / vol >= cfg["absorb_delta"]:
        sgn = 1 if bar.delta > 0 else -1
        progress = (bar.c - bar.o) * sgn / max(rng, st)
        if progress <= cfg["absorb_prog"] and rng <= 1.2 * ar:
            if sgn > 0:
                out.append(("absorb", -1, f"Поглощение покупок (медв.) delta {bar.delta / vol * 100:+.0f}%", 3))
            else:
                out.append(("absorb", 1, f"Поглощение продаж (быч.) delta {bar.delta / vol * 100:+.0f}%", 3))

    # дивергенция дельты
    lb = cfg["diverg_lb"]
    if len(hist) >= lb:
        seq = hist[-lb:] + [bar]
        cds, cd = [], 0.0
        for b in seq:
            cd += b.delta
            cds.append(cd)
        prev = seq[:-1]
        thr = 0.1 * av
        jh = max(range(len(prev)), key=lambda k: prev[k].h)
        jl = min(range(len(prev)), key=lambda k: prev[k].l)
        if bar.h > prev[jh].h and cds[-1] < cds[jh] - thr:
            out.append(("diverg", -1, "Дивергенция: новый максимум, дельта слабее", 2))
        if bar.l < prev[jl].l and cds[-1] > cds[jl] + thr:
            out.append(("diverg", 1, "Дивергенция: новый минимум, дельта сильнее", 2))

    # незавершённый аукцион
    if cfg.get("unfin") and len(bar.lv) >= 3:
        mx = max(sum(c) for c in bar.lv.values())
        top_i, bot_i = max(bar.lv), min(bar.lv)
        for idx, label, dirn in ((top_i, "максимум", -1), (bot_i, "минимум", 1)):
            b, a = bar.lv[idx]
            if mx > 0 and (a + b) >= 0.10 * mx and min(a, b) >= 0.25 * max(a, b) > 0:
                out.append(("unfin", dirn, f"Незавершённый аукцион на {label} ({idx * st:g})", 1))

    # всплеск объёма
    if av > 0 and vol >= cfg["spike_mult"] * av:
        out.append(("spike", 1 if bar.delta > 0 else -1, f"Всплеск объёма x{vol / av:.1f}", 1))
    return out


# ---------------------------------------------------------------- честная оценка


def wilson(n, wins, z=1.96):
    """95% доверительный интервал для доли верных: при малой выборке он широкий, и «60%» ничего не доказывает."""
    if n <= 0:
        return 0.0, 1.0
    p = wins / n
    den = 1 + z * z / n
    centre = p + z * z / (2 * n)
    margin = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (centre - margin) / den, (centre + margin) / den


def edge_label(n, wins, avg, min_n):
    """Вывод по накопленной статистике. Прибыль должна быть и после комиссий, и статистически отличаться от монетки."""
    if n < min_n:
        return "копится"
    lo, hi = wilson(n, wins)
    if lo > 0.5 and avg - FEE > 0:
        return "работает по сигналу (проверь ещё)"
    if hi < 0.5 and -avg - FEE > 0:
        return "работает ПРОТИВ сигнала (проверь ещё)"
    return "нет преимущества"


# ---------------------------------------------------------------- движок


class Engine:
    def __init__(self, cfg, log_path=None, stats_dir=None):
        self.cfg = cfg
        self.on_new_verdict = None      # функция(монета, сторона, символ, ключ): вызывается при каждом новом вердикте
        self.price_hook = None          # функция(символ, цена): вызывается на каждой сделке
        self.syms = {}
        self.log_path = log_path
        self.trade_count = {"BN": 0, "HL": 0}
        self.last_trade = {"BN": 0.0, "HL": 0.0}
        self.total_events = 0
        self.feed = deque(maxlen=300)   # лента всех сигналов для окна
        self.excluded = frozenset()     # скрытые монеты (базовые имена), их сигналы игнорируются
        self.clock = time.time          # часы движка: при проверке на истории подменяются на модельные
        self.record = None              # если список, в него складываются итоги проверок (для анализа)
        self.track_events = False       # проверка вперёд каждого отдельного сигнала (включает окно)
        self.estaged = deque()          # сигналы, ждущие входа на следующей свече
        self.epend = {h: deque() for h in EV_HORIZONS}
        self.liqs = {}                  # (биржа, монета) -> принудительные закрытия (время, $, сторона)
        folder = stats_dir or (os.path.dirname(log_path) if log_path else None)
        self.stats_path = os.path.join(folder, "signal_stats.json") if folder else None
        self.vlog_path = os.path.join(folder, "verdict_log.csv") if folder else None
        self.stats = {}        # ключ вердикта -> [проверено случаев, верных, сумма хода %]
        self.verdicts = []     # текущие вердикты для окна
        self.pending = deque() # вердикты, которые ждут проверки
        self.vlast = {}        # (монета, сторона) -> когда последний раз поставили на проверку
        self._stats_dirty = False
        self._stats_saved = 0.0
        self.load_stats()
        if log_path and not os.path.exists(log_path):
            with open(log_path, "w", newline="", encoding="utf-8") as f:
                csv.writer(f).writerow(["time", "exch", "symbol", "bar_start", "signal", "dir", "price", "text"])

    def sym(self, exch, name):
        key = (exch, name)
        s = self.syms.get(key)
        if s is None:
            s = self.syms[key] = Sym(exch, name)
        return s

    def trade(self, exch, name, px, qty, buy, ts_ms):
        s = self.sym(exch, name)
        if s.step is None:
            s.step = nice_step(px * self.cfg["step_pct"])
        tf_ms = self.cfg["tf"] * 1000
        t0 = ts_ms // tf_ms * tf_ms
        if s.cur is not None and t0 > s.cur.t0:
            self.close_bar(s)
        if s.cur is None:
            s.cur = Bar(t0, px)
        idx = math.floor(px / s.step + 1e-9)
        s.cur.add(px, idx, px * qty, buy)
        s.last_px = px
        if self.price_hook:
            self.price_hook(s, px)
        s.trades += 1
        self.trade_count[exch] += 1
        self.last_trade[exch] = time.time()

    def close_bar(self, s):
        bar, s.cur = s.cur, None
        if bar is None:
            return
        evs = analyze_closed(bar, s.hist, s, self.cfg)
        s.hist.append(bar)
        self.emit(s, bar, evs)

    def emit(self, s, bar, evs):
        if base_of(s.name) in self.excluded:
            return
        if s.vol24 is not None and s.vol24 < self.cfg["min_vol24"]:
            return      # тонкая монета: сигналы шумные, торговать нельзя
        now = self.clock()
        for name, dirn, text, weight in evs:
            key = (bar.t0, name, dirn)
            if key in s.seen:
                continue
            s.seen.add(key)
            if self.track_events and dirn != 0 and name in EV_TYPES:
                self.estaged.append((now + self.cfg["tf"], name, dirn, s))
            s.events.append((now, name, dirn, text, weight, bar.c))
            self.feed.append((now, s.exch, s.name, dirn, text, bar.c))
            self.total_events += 1
            if self.log_path:
                with open(self.log_path, "a", newline="", encoding="utf-8") as f:
                    csv.writer(f).writerow([time.strftime("%Y-%m-%d %H:%M:%S"), s.exch, s.name,
                                            time.strftime("%H:%M:%S", time.localtime(bar.t0 / 1000)),
                                            name, dirn, bar.c, text])
        if len(s.seen) > 400:
            s.seen = set(list(s.seen)[-200:])

    # ----------------------------------------------------- вердикты и точность

    def load_stats(self):
        if not self.stats_path:
            return
        try:
            with open(self.stats_path, encoding="utf-8-sig") as f:
                self.stats = {k: list(v) for k, v in json.load(f).items()}
        except (OSError, ValueError):
            self.stats = {}

    def save_stats(self):
        self._stats_dirty = False
        self._stats_saved = time.time()
        if not self.stats_path:
            return
        try:
            with open(self.stats_path, "w", encoding="utf-8") as f:
                json.dump(self.stats, f, ensure_ascii=False, indent=1)
        except OSError:
            pass

    def accuracy(self, key):
        n, wins, total = self.stats.get(key, [0, 0, 0.0])
        if not n:
            return 0, None, None
        return n, wins / n * 100.0, total / n

    def update_verdicts(self):
        """Складывает свежие сигналы по монете с обеих бирж и решает: лонг, шорт или неясно."""
        now = self.clock()
        keep = self.cfg["keep"]
        groups = {}
        for s in self.syms.values():
            base = base_of(s.name)
            if base in self.excluded:
                continue
            for e in s.events:
                if now - e[0] <= keep and e[2] != 0:
                    groups.setdefault(base, []).append((s, e))
        res = []
        for base, items in groups.items():
            lng = sum(e[4] for s, e in items if e[2] > 0)
            sht = sum(e[4] for s, e in items if e[2] < 0)
            if lng >= self.cfg["min_score"] and lng >= 2 * sht:
                d, score = 1, lng
            elif sht >= self.cfg["min_score"] and sht >= 2 * lng:
                d, score = -1, sht
            else:
                continue      # сигналы спорят друг с другом: решения нет
            agree = [(s, e) for s, e in items if e[2] == d]
            exs = sorted({s.exch for s, e in agree})
            tier = "A" if score < 5 else "B" if score < 8 else "C"
            key = f"{self.cfg['tf']}s-{tier}-{len(exs)}"
            wsum = {}
            for s, e in agree:
                wsum[s] = wsum.get(s, 0) + e[4]
            ps = max(wsum, key=wsum.get)
            if not ps.last_px:
                continue
            n, acc, avg = self.accuracy(key)
            res.append(dict(base=base, dir=d, score=score, key=key, exch=exs, px=ps.last_px, nsig=len(agree),
                            n=n, acc=acc, avg=avg, age=int(now - max(e[0] for s, e in agree))))
            if now - self.vlast.get((base, d), 0) >= self.cfg["eval_sec"]:
                self.vlast[(base, d)] = now
                self.pending.append((now + self.cfg["eval_sec"], key, base, d, ps, ps.last_px))
                if self.on_new_verdict:
                    self.on_new_verdict(base, d, ps, key)
        res.sort(key=lambda r: -r["score"])
        self.verdicts = res

    def settle(self):
        """Проверяет вердикты, которым пришло время: куда ушла цена за eval_sec."""
        now = self.clock()
        while self.pending and self.pending[0][0] <= now:
            due, key, base, d, ps, entry = self.pending.popleft()
            px = ps.last_px
            if not px or not entry:
                continue
            ret = (px / entry - 1) * 100.0 * d
            if self.record is not None:
                self.record.append((key, base, d, ret, (px / entry - 1) * 100.0))
            if ret != 0:   # цена не сдвинулась (тонкая монета): ни победа, ни поражение, в статистику не идёт
                st = self.stats.setdefault(key, [0, 0, 0.0])
                st[0] += 1
                st[1] += 1 if ret > 0 else 0
                st[2] += ret
                self._stats_dirty = True
            if self.vlog_path:
                try:
                    new = not os.path.exists(self.vlog_path)
                    with open(self.vlog_path, "a", newline="", encoding="utf-8") as f:
                        w = csv.writer(f)
                        if new:
                            w.writerow(["time", "coin", "side", "bucket", "entry", "exit", "move_pct_in_side"])
                        w.writerow([time.strftime("%Y-%m-%d %H:%M:%S"), base, "LONG" if d > 0 else "SHORT", key, entry, px, f"{ret:.4f}"])
                except OSError:
                    pass

    def liq_sum(self, exch, name, secs):
        """Принудительные закрытия за последние secs секунд: (закрыто лонгов $, закрыто шортов $)."""
        dq = self.liqs.get((exch, name))
        if not dq:
            return 0.0, 0.0
        now = self.clock()
        lng = sht = 0.0
        for t, usd, side in list(dq):
            if now - t <= secs:
                if side == "SELL":      # продажа по принуждению: закрыт лонг
                    lng += usd
                else:
                    sht += usd
        return lng, sht

    def track_step(self):
        """Проверка вперёд для каждого сигнала отдельно: вход на следующей свече, итог через 15 и 60 минут.
        Результат копится в signal_stats.json под ключами вида E:60s:spike:60m = [случаев, верных по сигналу, сумма хода %]."""
        if not self.track_events:
            return
        now = self.clock()
        while self.estaged and self.estaged[0][0] <= now:
            ft, name, d, s = self.estaged.popleft()
            px = s.last_px
            if not px:
                continue
            for h in EV_HORIZONS:
                self.epend[h].append((ft + h, name, d, s, px))
        for h, q in self.epend.items():
            while q and q[0][0] <= now:
                _, name, d, s, entry = q.popleft()
                px = s.last_px
                if not px or not entry:
                    continue
                ret = (px / entry - 1) * 100.0 * d
                if ret != 0:
                    st = self.stats.setdefault(f"E:{self.cfg['tf']}s:{name}:{h // 60}m", [0, 0, 0.0])
                    st[0] += 1
                    st[1] += 1 if ret > 0 else 0
                    st[2] += ret
                    self._stats_dirty = True

    def set_tf(self, tf):
        """Смена длины свечи на лету: накопленные свечи сбрасываются, сигналы остаются."""
        self.cfg["tf"] = tf
        for s in self.syms.values():
            s.cur = None
            s.hist.clear()

    def tick(self):
        """Вызывается раз в секунду: закрывает устаревшие свечи, смотрит формирующуюся."""
        now_ms = int(self.clock() * 1000)
        tf_ms = self.cfg["tf"] * 1000
        for s in self.syms.values():
            if s.cur is not None and now_ms >= s.cur.t0 + tf_ms:
                self.close_bar(s)
            elif s.cur is not None:
                self.emit(s, s.cur, analyze_forming(s.cur, s.hist, s, self.cfg))
        self.update_verdicts()
        self.settle()
        self.track_step()
        if self._stats_dirty and time.time() - self._stats_saved > 30:
            self.save_stats()

    # --------------------------------------------------------------- вывод

    def rows(self):
        now = self.clock()
        keep = self.cfg["keep"]
        res = []
        for s in self.syms.values():
            if base_of(s.name) in self.excluded:
                continue
            evs = [e for e in s.events if now - e[0] <= keep]
            if not evs:
                continue
            score = sum(e[4] for e in evs)
            res.append((score, s, evs))
        res.sort(key=lambda r: (-r[0], r[1].name))
        return res

    def render(self, max_rows=25):
        w = shutil.get_terminal_size((140, 40)).columns
        now = time.time()
        lines = []
        n_syms = len(self.syms)
        feed = []
        for ex in ("BN", "HL"):
            ago = now - self.last_trade[ex] if self.last_trade[ex] else None
            ok = ago is not None and ago < 15
            feed.append(f"{ex}:{GREEN + 'ok' + RST if ok else RED + 'нет данных' + RST} ({self.trade_count[ex]} сделок)")
        lines.append(f"{BOLD}Footprint-скринер{RST}  свеча {self.cfg['tf']}с  монет: {n_syms}  сигналов всего: {self.total_events}  "
                     + "  ".join(feed))
        lines.append(DIM + "Ctrl+C = выход. Сигнал живёт %d с. Лог: signals_log.csv. Это не торговый совет." % self.cfg["keep"] + RST)
        lines.append("")
        hdr = f"{'Биржа':<5} {'Монета':<14} {'Цена':>12} {'Δ свечи':>9} {'Объём':>9}  Сигналы (свежие сверху)"
        lines.append(BOLD + hdr + RST)
        rows = self.rows()
        if not rows:
            warm = max(0, self.cfg["warm"] * self.cfg["tf"])
            lines.append(DIM + f"Пока сигналов нет. Для средних значений нужно около {warm} с накопления, потерпи." + RST)
        for score, s, evs in rows[:max_rows]:
            cur = s.cur
            dl = f"{cur.delta / cur.vol * 100:+.0f}%" if cur and cur.vol else "-"
            vl = fmt_usd(cur.vol) if cur else "-"
            head = f"{s.exch:<5} {s.name:<14} {s.last_px:>12g} {dl:>9} {vl:>9}  "
            parts = []
            for t, name, dirn, text, wgt, px in sorted(evs, key=lambda e: -e[0])[:3]:
                col = GREEN if dirn > 0 else RED if dirn < 0 else YEL
                arrow = "▲" if dirn > 0 else "▼" if dirn < 0 else "■"
                parts.append(f"{col}{arrow} {text}{RST}{DIM} ({int(now - t)}с){RST}")
            lines.append(head + "  |  ".join(parts))
        return "\n".join(lines)


def fmt_usd(x):
    for lim, suf in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if x >= lim:
            return f"{x / lim:.1f}{suf}"
    return f"{x:.0f}"


# ---------------------------------------------------------------- биржи


def http_json(url, data=None):
    req = urllib.request.Request(url, headers={"Content-Type": "application/json", "User-Agent": "footprint-screener"})
    if data is not None:
        req.data = json.dumps(data).encode()
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read().decode())


async def binance_feed(engine, top):
    loop = asyncio.get_running_loop()
    backoff = 2
    while True:
        try:
            tick = await loop.run_in_executor(None, http_json, "https://fapi.binance.com/fapi/v1/ticker/24hr")
            pairs = [t for t in tick if t["symbol"].endswith("USDT") and "_" not in t["symbol"]]
            pairs.sort(key=lambda t: float(t["quoteVolume"]), reverse=True)
            names = [t["symbol"] for t in pairs[:top]]
            for t in pairs[:top]:
                engine.sym("BN", t["symbol"]).vol24 = float(t["quoteVolume"])
            # потоки сделок Binance Futures работают по адресу /market/
            url = "wss://fstream.binance.com/market/stream?streams=" + "/".join(n.lower() + "@aggTrade" for n in names)
            async with websockets.connect(url, max_size=None, ping_interval=20) as ws:
                backoff = 2
                async for raw in ws:
                    d = json.loads(raw).get("data", {})
                    if d.get("e") != "aggTrade":
                        continue
                    # m == True: покупатель мейкер, значит рыночная ПРОДАЖА
                    engine.trade("BN", d["s"], float(d["p"]), float(d["q"]), not d["m"], int(d["T"]))
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            engine.last_trade["BN"] = 0.0
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


async def hyperliquid_feed(engine, top):
    loop = asyncio.get_running_loop()
    backoff = 2
    while True:
        try:
            meta = await loop.run_in_executor(None, http_json, "https://api.hyperliquid.xyz/info",
                                              {"type": "metaAndAssetCtxs"})
            universe, ctxs = meta[0]["universe"], meta[1]
            coins = []
            for u, c in zip(universe, ctxs):
                if u.get("isDelisted"):
                    continue
                coins.append((float(c.get("dayNtlVlm", 0) or 0), u["name"]))
            coins.sort(reverse=True)
            names = [n for _, n in coins[:top]]
            for v, n in coins[:top]:
                engine.sym("HL", n).vol24 = v
            async with websockets.connect("wss://api.hyperliquid.xyz/ws", max_size=None, ping_interval=None) as ws:
                for n in names:
                    await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": n}}))
                backoff = 2

                async def pinger():
                    while True:
                        await asyncio.sleep(30)
                        await ws.send(json.dumps({"method": "ping"}))

                pt = asyncio.create_task(pinger())
                try:
                    async for raw in ws:
                        m = json.loads(raw)
                        if m.get("channel") != "trades":
                            continue
                        for t in m["data"]:
                            # side "B": агрессор покупает (рыночная покупка), "A": продаёт
                            engine.trade("HL", t["coin"], float(t["px"]), float(t["sz"]), t["side"] == "B", int(t["time"]))
                finally:
                    pt.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            engine.last_trade["HL"] = 0.0
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


def oi_change(s, secs, now):
    """Изменение открытого интереса за secs секунд, %. None, если истории пока мало."""
    h = s.oi_hist
    if len(h) < 2:
        return None
    cur_t, cur = h[-1]
    base = None
    for t, v in h:
        if t >= now - secs:
            base = (t, v)
            break
    if base is None or cur_t - base[0] < 0.6 * secs or base[1] <= 0:
        return None
    return (cur / base[1] - 1) * 100.0


def fetch_bn_oi(names):
    out = {}
    for n in names:
        try:
            out[n] = float(http_json(f"https://fapi.binance.com/fapi/v1/openInterest?symbol={n}")["openInterest"])
        except Exception:  # noqa: BLE001
            pass
    return out


async def metrics_feed(engine):
    """Раз в 30 секунд: открытый интерес и фандинг по монетам, которые уже в работе (Binance и Hyperliquid)."""
    loop = asyncio.get_running_loop()
    await asyncio.sleep(8)               # дать основным потокам создать монеты
    while True:
        now = time.time()
        try:
            meta = await loop.run_in_executor(None, http_json, "https://api.hyperliquid.xyz/info", {"type": "metaAndAssetCtxs"})
            for u, c in zip(meta[0]["universe"], meta[1]):
                s = engine.syms.get(("HL", u["name"]))
                if s is None:
                    continue
                mark = float(c.get("markPx") or 0)
                oi = float(c.get("openInterest") or 0)
                s.funding = float(c.get("funding") or 0) * 8 * 100       # у Hyperliquid ставка почасовая, приводим к 8 часам
                if mark and oi:
                    s.oi_hist.append((now, oi * mark))
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            pass
        try:
            prem = await loop.run_in_executor(None, http_json, "https://fapi.binance.com/fapi/v1/premiumIndex")
            marks = {p["symbol"]: (float(p["markPrice"]), float(p["lastFundingRate"])) for p in prem}
            names = [n for (ex, n) in list(engine.syms) if ex == "BN" and n in marks]
            for n in names:
                engine.syms[("BN", n)].funding = marks[n][1] * 100
            oi = await loop.run_in_executor(None, fetch_bn_oi, names)
            for n, v in oi.items():
                engine.syms[("BN", n)].oi_hist.append((now, v * marks[n][0]))
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            pass
        await asyncio.sleep(25)


async def binance_liq_feed(engine):
    """Принудительные закрытия позиций на Binance Futures (публичный поток). У Hyperliquid такого потока нет."""
    backoff = 2
    while True:
        try:
            async with websockets.connect("wss://fstream.binance.com/market/ws/!forceOrder@arr", max_size=None, ping_interval=20) as ws:
                backoff = 2
                async for raw in ws:
                    o = json.loads(raw).get("o") or {}
                    px = float(o.get("ap") or 0) or float(o.get("p") or 0)
                    q = float(o.get("z") or 0) or float(o.get("q") or 0)
                    if px * q <= 0 or "s" not in o:
                        continue
                    engine.liqs.setdefault(("BN", o["s"]), deque(maxlen=500)).append((time.time(), px * q, o.get("S", "")))
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


async def ui_loop(engine, rows, run_seconds):
    os.system("")  # включает ANSI-цвета в Windows
    started = time.time()
    last_draw = 0
    while True:
        await asyncio.sleep(1)
        engine.tick()
        if time.time() - last_draw >= 2:
            last_draw = time.time()
            text = engine.render(rows)
            if run_seconds:
                print(text + "\n")
            else:
                sys.stdout.write("\033[H\033[J" + text + "\n")
                sys.stdout.flush()
        if run_seconds and time.time() - started >= run_seconds:
            return


# ---------------------------------------------------------------- самопроверка


def selftest():
    cfg = dict(DEFAULTS)
    cfg["min_usd"] = 1
    cfg["min_bar_usd"] = 1
    cfg["unfin"] = True
    ok = True

    def check(name, cond):
        nonlocal ok
        print(("OK   " if cond else "FAIL ") + name)
        ok = ok and cond

    s = Sym("BN", "TEST")
    s.step = 1.0

    # 1. стек покупок: Ask на уровнях 101..104 в 5 раз больше Bid уровнем ниже
    b = Bar(0, 100.0)
    for i in range(100, 105):
        b.add(float(i), i, 10.0, False)       # Bid 10 на каждом
        b.add(float(i), i, 60.0, True)        # Ask 60 на каждом
    buy, sell = find_stacks(b, cfg)
    check("стек покупок найден", buy is not None and buy[0] >= 3)
    check("стек продаж не найден при равных объёмах", sell is None)

    # 2. стек продаж
    b = Bar(0, 100.0)
    for i in range(100, 105):
        b.add(float(i), i, 60.0, False)
        b.add(float(i), i, 10.0, True)
    buy, sell = find_stacks(b, cfg)
    check("стек продаж найден", sell is not None and sell[0] >= 3)

    # 3. поглощение: у всех прошлых свечей объём 100 и диапазон 10, у новой объём 400, дельта +, цена стоит
    hist = []
    for k in range(10):
        h = Bar(k, 100.0)
        h.add(100.0, 100, 50.0, True)
        h.add(110.0, 110, 50.0, False)
        hist.append(h)
    cur = Bar(99, 105.0)
    cur.add(105.0, 105, 300.0, True)
    cur.add(106.0, 106, 100.0, False)
    cur.add(105.0, 105, 0.0, True)
    cur.o, cur.c = 105.0, 105.0
    evs = analyze_closed(cur, hist, s, cfg)
    check("поглощение покупок найдено", any(e[0] == "absorb" and e[1] == -1 for e in evs))

    # 4. дивергенция: цена делает новый максимум, дельта падает
    hist = []
    for k in range(10):
        h = Bar(k, 100.0 + k)
        h.add(100.0 + k, 100 + k, 100.0, True)
        h.add(101.0 + k, 101 + k, 20.0, False)
        hist.append(h)
    cur = Bar(99, 112.0)
    cur.add(112.0, 112, 30.0, True)
    cur.add(115.0, 115, 120.0, False)
    evs = analyze_closed(cur, hist, s, cfg)
    check("медвежья дивергенция найдена", any(e[0] == "diverg" and e[1] == -1 for e in evs))

    # 5. незавершённый аукцион на максимуме
    cur = Bar(99, 100.0)
    cur.add(100.0, 100, 100.0, True)
    cur.add(103.0, 103, 80.0, True)
    cur.add(105.0, 105, 40.0, True)
    cur.add(105.0, 105, 30.0, False)
    hist = [Bar(k, 100.0) for k in range(10)]
    for h in hist:
        h.add(100.0, 100, 100.0, True)
    evs = analyze_closed(cur, hist, s, cfg)
    check("незавершённый аукцион на максимуме найден", any(e[0] == "unfin" for e in evs))

    # 6. движок: сделки превращаются в свечи
    eng = Engine(dict(cfg, tf=60))
    for i in range(10):
        eng.trade("BN", "X", 100.0 + i * 0.01, 1.0, i % 2 == 0, 60000 + i)
    eng.trade("BN", "X", 100.0, 1.0, True, 120000)
    sx = eng.sym("BN", "X")
    check("свеча закрылась и попала в историю", len(sx.hist) == 1 and sx.hist[0].vol > 0)

    # 7. вердикт и проверка точности
    eng = Engine(dict(cfg, eval_sec=0, tf=60))
    sv = eng.sym("BN", "ETHUSDT")
    sh = eng.sym("HL", "ETH")
    sv.last_px = sh.last_px = 100.0
    now = time.time()
    sv.events.append((now, "stack", 1, "t", 3, 100.0))
    sh.events.append((now, "spike", 1, "t", 1, 100.0))
    eng.update_verdicts()
    check("вердикт ЛОНГ по ETH с двух бирж", len(eng.verdicts) == 1 and eng.verdicts[0]["dir"] == 1 and len(eng.verdicts[0]["exch"]) == 2)
    sv.last_px = 101.0
    eng.settle()
    n, acc, avg = eng.accuracy("60s-A-2")
    check("после роста цены лонг засчитан верным", n == 1 and acc == 100.0 and avg > 0)
    sv.events.append((now, "stack", -1, "t", 3, 100.0))
    sh.events.append((now, "absorb", -1, "t", 3, 100.0))
    eng.update_verdicts()
    check("спорящие сигналы не дают вердикта", all(v["base"] != "ETH" for v in eng.verdicts))

    # 8. честная оценка
    check("малая выборка: копится", edge_label(5, 5, 1.0, 20) == "копится")
    check("50% на большой выборке: нет преимущества", edge_label(1000, 500, 0.0, 20) == "нет преимущества")
    check("60% и ход выше комиссии: работает по сигналу", edge_label(1000, 600, 0.2, 20).startswith("работает по сигналу"))
    check("40% и обратный ход выше комиссии: работает против", "ПРОТИВ" in edge_label(1000, 400, -0.2, 20))
    check("60%, но ход ниже комиссии: нет преимущества", edge_label(1000, 600, 0.05, 20) == "нет преимущества")

    # 9. проверка вперёд и фильтр ликвидности
    eng = Engine(dict(cfg, tf=60))
    eng.track_events = True
    sim = [1000.0]
    eng.clock = lambda: sim[0]
    sx = eng.sym("BN", "XUSDT")
    sx.last_px, sx.vol24 = 100.0, 1e9
    thin = eng.sym("BN", "THINUSDT")
    thin.last_px, thin.vol24 = 100.0, 1e6
    eng.emit(sx, Bar(1_000_000, 100.0), [("spike", 1, "t", 1)])
    eng.emit(thin, Bar(1_000_000, 100.0), [("spike", 1, "t", 1)])
    check("тонкая монета не даёт сигналов", eng.total_events == 1)
    sim[0] = 1061.0
    eng.track_step()
    sx.last_px = 101.0
    sim[0] = 1061.0 + 901
    eng.track_step()
    st = eng.stats.get("E:60s:spike:15m")
    check("сигнал проверен через 15 минут и засчитан верным", st is not None and st[0] == 1 and st[1] == 1 and st[2] > 0)

    print("\nВсё в порядке." if ok else "\nЕсть ошибки.")
    return 0 if ok else 1


# ---------------------------------------------------------------- запуск


async def main_async(args):
    cfg = dict(DEFAULTS)
    for k in ("tf", "top", "ratio", "stack", "step_pct", "keep", "min_usd", "min_bar_usd"):
        v = getattr(args, k)
        if v is not None:
            cfg[k] = v
    cfg["unfin"] = args.unfinished
    log = None if args.no_log else os.path.join(os.path.dirname(os.path.abspath(__file__)), "signals_log.csv")
    eng = Engine(cfg, log)
    tasks = []
    if args.exchange in ("both", "binance"):
        tasks.append(asyncio.create_task(binance_feed(eng, cfg["top"])))
    if args.exchange in ("both", "hyperliquid"):
        tasks.append(asyncio.create_task(hyperliquid_feed(eng, cfg["top"])))
    ui = asyncio.create_task(ui_loop(eng, args.rows, args.run_seconds))
    try:
        await ui
    finally:
        for t in tasks:
            t.cancel()


def main():
    p = argparse.ArgumentParser(description="Footprint-скринер Binance + Hyperliquid")
    p.add_argument("--exchange", choices=["both", "binance", "hyperliquid"], default="both")
    p.add_argument("--top", type=int, help="монет на каждой бирже (по умолчанию 30)")
    p.add_argument("--tf", type=int, help="длина свечи в секундах (по умолчанию 60)")
    p.add_argument("--ratio", type=float, help="порог дисбаланса, 3.0 = 300%%")
    p.add_argument("--stack", type=int, help="минимум уровней в стеке (по умолчанию 3)")
    p.add_argument("--step-pct", dest="step_pct", type=float, help="шаг уровня, доля цены (0.0002 = 0.02%%)")
    p.add_argument("--keep", type=int, help="сколько секунд держать сигнал в таблице")
    p.add_argument("--min-usd", dest="min_usd", type=float, help="минимальный объём уровня в USD")
    p.add_argument("--min-bar-usd", dest="min_bar_usd", type=float, help="игнорировать свечи с объёмом меньше (USD, по умолчанию 5000)")
    p.add_argument("--unfinished", action="store_true", help="включить сигнал незавершённого аукциона (по умолчанию выключен: очень частый)")
    p.add_argument("--rows", type=int, default=25)
    p.add_argument("--no-log", action="store_true", help="не писать signals_log.csv")
    p.add_argument("--run-seconds", type=int, default=0, help="работать N секунд и выйти (для проверки)")
    p.add_argument("--selftest", action="store_true", help="проверить логику сигналов без сети")
    args = p.parse_args()
    if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:  # noqa: BLE001
            pass
    if args.selftest:
        sys.exit(selftest())
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        print("\nВыход.")


if __name__ == "__main__":
    main()
