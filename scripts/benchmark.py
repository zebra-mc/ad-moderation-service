"""Серия замеров на локальном стенде с отдельным отчетом по текущей версии."""
import asyncio
import json
import os
import shutil
from datetime import datetime
from types import SimpleNamespace

import httpx

from scripts import load_test
from scripts.demo import API, GRAFANA, ROOT, processes, wait_ready


def milliseconds(iso):
    return int(datetime.fromisoformat(iso).timestamp() * 1000)


async def dashboard(row, destination):
    from playwright.async_api import async_playwright

    url = (f"{GRAFANA}/d/moderation/moderation-service?from={milliseconds(row['start'])}"
           f"&to={milliseconds(row['end'])}&kiosk")
    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page(viewport={"width": 1720, "height": 1020})
        await page.goto(url, wait_until="domcontentloaded")
        await page.get_by_text("RPS by path", exact=True).first.wait_for()
        await asyncio.sleep(6)
        await page.screenshot(path=destination)
        await browser.close()


def conclusions(rows):
    cold = [r for r in rows if r["cache_state"] == "cold" and load_test.comparable(r, for_limit=True)]
    if len(cold) < 2:
        return []
    low, high = cold[-2:]
    if any(r[k] is None for r in (low, high) for k in ("acquire_p95", "cpu_peak")):
        return []
    wait = high["acquire_p95"]
    text = (f"При росте нагрузки с {low['rate']} до {high['rate']} RPS "
            f"p95 ожидания соединения с PostgreSQL изменился с {low['acquire_p95']*1000:.2f} "
            f"до {wait*1000:.2f} мс. Пиковое потребление CPU процессом API составило "
            f"{high['cpu_peak']:.2f} ядра.")
    if wait > .1:
        text += " Заметный вклад в задержку внесло ожидание свободного соединения с БД."
    elif high["cpu_peak"] >= .95:
        text += " Процесс API был близок к загрузке одного ядра."
    return ["", text]


def run_options(rate, cold):
    name = f"final-{'cold' if cold else 'warm'}-{rate}"
    # При 30 и 100 RPS используем тот же расчет числа VU, что и при ручном запуске.
    initial, maximum = (None, None) if rate < 200 else (max(400, rate), max(1000, rate * 2))
    return SimpleNamespace(name=name, rate=rate, duration="90s", cold=cold,
                           pre_allocated_vus=initial, max_vus=maximum)


async def measure(rate, cold):
    args = run_options(rate, cold)
    row = await asyncio.to_thread(load_test.run, args)
    if row["unexpected_4xx"]:
        raise RuntimeError(f"Check seed IDs in {args.name}")
    if row["prom_availability"] is None or row["prom_fast_ratio"] is None:
        raise RuntimeError(f"Missing SLI for {args.name}")
    return row


async def main():
    if not (ROOT / "load/item_ids.json").is_file():
        raise SystemExit("Run python -m scripts.prepare first")
    env = dict(os.environ, MODEL_MAX_CONCURRENCY="0", MODEL_FAILURE_RATE="0",
               MODEL_DELAY_MIN_S="0.05", MODEL_DELAY_MAX_S="0.3", MODEL_TIMEOUT_S="3")
    rows = []
    repeat_pair = False
    with processes(env=env) as children:
        async with httpx.AsyncClient(base_url=API, timeout=6, trust_env=False) as client:
            await wait_ready(client, children)
        for rate in (30, 100, 200, 250, 300, 400, 500, 600, 700, 800):
            row = await measure(rate, True)
            rows.append(row)
            if rate == 30 or (rate == 200 and repeat_pair):
                warm = await measure(rate, False)
                rows.append(warm)
                repeat_pair = not (load_test.comparable(row) and load_test.comparable(warm))
            if rate >= 300 and load_test.comparable(row, for_limit=True) and not load_test.meets_targets(row):
                break

        directory = ROOT / "docs/benchmark"
        if (directory / "results.json").exists():
            backup = ROOT / "logs" / ("benchmark-" + datetime.now().strftime("%Y%m%d-%H%M%S"))
            shutil.copytree(directory, backup)
        directory.mkdir(exist_ok=True)
        last = rows[-1]
        await dashboard(last, directory / "dashboard.png")
        (directory / "results.json").write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")
        lines = ["### Повторная проверка после перехода на один JOIN", "",
                 "[Исходные значения](docs/benchmark/results.json). Один процесс API без лимита, "
                 "1000 объявлений, по 90 секунд на прогон. Время в таблице указано в UTC.", ""]
        lines += load_test.measurements(rows) + conclusions(rows)
        lines += ["", f"![Grafana при {last['rate']} RPS](docs/benchmark/dashboard.png)"]
        load_test.replace_section(ROOT / "README.md", "current-load", "\n".join(lines))
    print("Saved docs/benchmark and README.md")


if __name__ == "__main__":
    asyncio.run(main())
