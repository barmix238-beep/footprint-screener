"""Бумажная торговля (симулятор) поверх скринера: настоящих денег и ордеров нет.

Правила:
  - вход в сделку по вердикту скринера на следующей свече, по цене рынка;
  - три режима сразу: «все вердикты», «шанс > 50%» и «шанс > 52%» (шанс = накопленная точность таких же вердиктов, не меньше 20 случаев);
  - закрытие, когда цена впервые доходит до +1% (тейк) или -1% (стоп), или через 4 часа по рынку;
  - из каждой сделки вычитается комиссия 0,08% за круг; цена выхода берётся по первой сделке за уровнем (это уже включает проскальзывание).
Состояние (открытые позиции, итоги) сохраняется в файлы, чтобы работа продолжалась между запусками."""
import csv
import json
import os
import time

import footprint_screener as fs

TP = 1.0
SL = 1.0
FEE = fs.FEE
MAX_HOLD = 4 * 3600
MODES = {
    "all": ("все вердикты", lambda n, acc: True),
    "acc50": ("шанс > 50%", lambda n, acc: n >= 20 and acc > 50.0),
    "acc52": ("шанс > 52%", lambda n, acc: n >= 20 and acc > 52.0),
}


class Paper:
    def __init__(self, engine, folder):
        self.e = engine
        self.folder = folder
        self.state_path = os.path.join(folder, "paper_state.json")
        self.trades_path = os.path.join(folder, "paper_trades.csv")
        self.staged = []                                   # (время входа, монета, сторона, символ, ключ, n, точность)
        self.open = {m: [] for m in MODES}
        self.totals = {m: dict(n=0, tp=0, sl=0, to=0, total=0.0, wins=0) for m in MODES}
        self.recent = []                                   # последние закрытые сделки для отчёта
        self.load()
        engine.on_new_verdict = self.on_verdict
        engine.price_hook = self.on_price

    # ---------------------------------------------------------------- состояние

    def load(self):
        try:
            with open(self.state_path, encoding="utf-8") as f:
                st = json.load(f)
        except (OSError, ValueError):
            return
        for m in MODES:
            if m in st.get("totals", {}):
                self.totals[m].update(st["totals"][m])
            for p in st.get("open", {}).get(m, []):
                p["s"] = self.e.sym(p["exch"], p["name"])
                self.open[m].append(p)
        self.recent = st.get("recent", [])[-30:]

    def save(self):
        st = dict(totals=self.totals, recent=self.recent[-30:], saved=time.strftime("%Y-%m-%d %H:%M:%S"),
                  open={m: [{k: v for k, v in p.items() if k != "s"} for p in lst] for m, lst in self.open.items()})
        try:
            with open(self.state_path, "w", encoding="utf-8") as f:
                json.dump(st, f, ensure_ascii=False, indent=1)
        except OSError:
            pass

    # ---------------------------------------------------------------- вход

    def on_verdict(self, base, d, ps, key):
        n, acc, _ = self.e.accuracy(key)
        self.staged.append((self.e.clock() + self.e.cfg["tf"], base, d, ps, key, n, acc or 0.0))

    def step(self):
        """Раз в секунду: входы на следующей свече и закрытие по времени."""
        now = self.e.clock()
        while self.staged and self.staged[0][0] <= now:
            _, base, d, ps, key, n, acc = self.staged.pop(0)
            px = ps.last_px
            if not px:
                continue
            for m, (_, pred) in MODES.items():
                if not pred(n, acc):
                    continue
                if any(p["base"] == base and p["d"] == d for p in self.open[m]):
                    continue
                self.open[m].append(dict(base=base, d=d, s=ps, exch=ps.exch, name=ps.name, entry=px, key=key, t=now,
                                         tp=px * (1 + TP / 100 * d), sl=px * (1 - SL / 100 * d), n=n, acc=round(acc, 1)))
        for m in MODES:
            for p in list(self.open[m]):
                if now - p["t"] >= MAX_HOLD and p["s"].last_px:
                    self.close(m, p, p["s"].last_px, "время")

    # ---------------------------------------------------------------- выход

    def on_price(self, s, px):
        for m in MODES:
            for p in self.open[m]:
                if p["s"] is not s:
                    continue
                if p["d"] > 0:
                    hit = "стоп" if px <= p["sl"] else "тейк" if px >= p["tp"] else None
                else:
                    hit = "стоп" if px >= p["sl"] else "тейк" if px <= p["tp"] else None
                if hit:
                    self.close(m, p, px, hit)
                    break

    def close(self, m, p, px, reason):
        if p not in self.open[m]:
            return
        self.open[m].remove(p)
        ret = (px / p["entry"] - 1) * 100 * p["d"] - FEE
        t = self.totals[m]
        t["n"] += 1
        t["total"] += ret
        t["wins"] += 1 if ret > 0 else 0
        t["tp"] += reason == "тейк"
        t["sl"] += reason == "стоп"
        t["to"] += reason == "время"
        now = self.e.clock()
        row = [time.strftime("%Y-%m-%d %H:%M:%S"), m, p["base"], "LONG" if p["d"] > 0 else "SHORT", p["entry"], px, reason,
               f"{ret:.3f}", f"{(now - p['t']) / 60:.1f}", p["key"], p["n"], p["acc"]]
        new = not os.path.exists(self.trades_path)
        try:
            with open(self.trades_path, "a", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                if new:
                    w.writerow(["time", "mode", "coin", "side", "entry", "exit", "reason", "net_pct", "hold_min", "bucket", "n_at_entry", "acc_at_entry"])
                w.writerow(row)
        except OSError:
            pass
        self.recent.append(dict(t=row[0], mode=m, coin=p["base"], side=row[3], reason=reason, ret=round(ret, 3)))

    # ---------------------------------------------------------------- отчёт

    def summary_md(self, status_line=""):
        lines = ["# Бумажная торговля и проверка вперёд", "",
                 f"Обновлено: {time.strftime('%Y-%m-%d %H:%M:%S')} (время сервера). {status_line}", "",
                 f"Правила: вход по вердикту на следующей свече, закрытие при +{TP}% или -{SL}%, комиссия {FEE}% за круг, максимум {MAX_HOLD // 3600} ч в сделке. "
                 f"Безубыточная доля тейков при таких условиях: {(1 + FEE) / 2 * 100:.2f}%.", "",
                 "## Итоги по режимам", "",
                 "| Режим | Сделок | Тейк | Стоп | По времени | Доля тейков | Сумма после комиссий | Среднее за сделку | Открыто |",
                 "|---|---|---|---|---|---|---|---|---|"]
        for m, (name, _) in MODES.items():
            t = self.totals[m]
            lvl = t["tp"] + t["sl"]
            wr = f"{t['tp'] / lvl * 100:.1f}%" if lvl else "-"
            avg = f"{t['total'] / t['n']:+.3f}%" if t["n"] else "-"
            lines.append(f"| {name} | {t['n']} | {t['tp']} | {t['sl']} | {t['to']} | {wr} | {t['total']:+.2f}% | {avg} | {len(self.open[m])} |")
        lines += ["", "## Проверка вперёд по каждому сигналу", "",
                  "Вход на следующей свече, итог через 15 и 60 минут; ход после комиссии. «Вывод» появляется только при достаточной выборке.", "",
                  "| Сигнал | Горизонт | Случаев | Точность по сигналу | Ход ПО сигналу | Ход ПРОТИВ сигнала | Вывод |", "|---|---|---|---|---|---|---|"]
        names = {"stack": "Стек дисбалансов", "absorb": "Поглощение", "diverg": "Дивергенция дельты", "spike": "Всплеск объёма"}
        tf = self.e.cfg["tf"]
        for nm in fs.EV_TYPES:
            for h in fs.EV_HORIZONS:
                n, wins, tot = self.e.stats.get(f"E:{tf}s:{nm}:{h // 60}m", [0, 0, 0.0])
                if not n:
                    lines.append(f"| {names[nm]} | {h // 60} мин | 0 | - | - | - | копится |")
                    continue
                avg = tot / n
                lines.append(f"| {names[nm]} | {h // 60} мин | {n} | {wins / n * 100:.1f}% | {avg - FEE:+.3f}% | {-avg - FEE:+.3f}% | "
                             f"{fs.edge_label(n, wins, avg, 100)} |")
        lines += ["", "## Точность вердиктов по корзинам", "", "| Корзина | Проверено | Точность | Средний ход |", "|---|---|---|---|"]
        for k in sorted(k for k in self.e.stats if not k.startswith("E:")):
            n, acc, avg = self.e.accuracy(k)
            if n:
                lines.append(f"| {k} | {n} | {acc:.1f}% | {avg:+.3f}% |")
        if self.recent:
            lines += ["", "## Последние закрытые сделки", "", "| Время | Режим | Монета | Сторона | Причина | Результат |", "|---|---|---|---|---|---|"]
            for r in self.recent[-15:][::-1]:
                lines.append(f"| {r['t']} | {MODES[r['mode']][0]} | {r['coin']} | {r['side']} | {r['reason']} | {r['ret']:+.3f}% |")
        lines += ["", "Это симуляция без реальных денег. Вывод «работает» нужно подтверждать долго и на разных рынках; один хороший период ничего не доказывает.", ""]
        return "\n".join(lines)
