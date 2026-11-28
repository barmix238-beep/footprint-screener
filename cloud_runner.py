#!/usr/bin/env python3
"""Запуск скринера и бумажной торговли без окна (для облака GitHub Actions или любого сервера).

Работает указанное число минут, раз в 5 минут сохраняет итоги в папку data/, в конце пишет data/summary.md.
Состояние (статистика проверок, открытые бумажные сделки) продолжается между запусками.

Пример:  python cloud_runner.py --minutes 340
"""
import argparse
import asyncio
import os
import sys
import time

import footprint_screener as fs
from paper import Paper

HERE = os.path.dirname(os.path.abspath(__file__))


async def main_async(args):
    data = os.path.abspath(args.data_dir)
    os.makedirs(data, exist_ok=True)
    cfg = dict(fs.DEFAULTS)
    cfg.update(tf=args.tf, top=args.top, unfin=False, min_vol24=args.min_vol24_m * 1e6)
    eng = fs.Engine(cfg, None, stats_dir=data)
    eng.track_events = True
    paper = Paper(eng, data)
    tasks = [asyncio.create_task(fs.binance_feed(eng, args.top)), asyncio.create_task(fs.hyperliquid_feed(eng, args.top))]
    started = time.time()
    last_save = started

    def status():
        now = time.time()
        parts = []
        for ex, nm in (("BN", "Binance"), ("HL", "Hyperliquid")):
            ok = eng.last_trade[ex] and now - eng.last_trade[ex] < 30
            parts.append(f"{nm}: {'данные идут' if ok else 'НЕТ ДАННЫХ'} ({eng.trade_count[ex]} сделок)")
        return " · ".join(parts) + f" · монет в работе: {len(eng.syms)}"

    def write_all():
        eng.save_stats()
        paper.save()
        with open(os.path.join(data, "summary.md"), "w", encoding="utf-8") as f:
            f.write(paper.summary_md(status()))

    print("Старт.", flush=True)
    try:
        while time.time() - started < args.minutes * 60:
            await asyncio.sleep(1)
            eng.tick()
            paper.step()
            if time.time() - last_save >= 300:
                last_save = time.time()
                write_all()
                print(time.strftime("%H:%M:%S"), status(), "| вердиктов в статистике:",
                      sum(v[0] for k, v in eng.stats.items() if not k.startswith("E:")), flush=True)
    finally:
        for t in tasks:
            t.cancel()
        write_all()
        print("Итоги записаны в", data, flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=340, help="сколько минут работать (в облаке лимит задачи 6 часов)")
    ap.add_argument("--tf", type=int, default=60, help="длина свечи, секунд")
    ap.add_argument("--top", type=int, default=50, help="монет на каждой бирже")
    ap.add_argument("--min-vol24-m", dest="min_vol24_m", type=float, default=50, help="минимальный суточный оборот монеты, $ млн")
    ap.add_argument("--data-dir", default=os.path.join(HERE, "data"))
    args = ap.parse_args()
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:  # noqa: BLE001
        pass
    asyncio.run(main_async(args))


if __name__ == "__main__":
    main()
