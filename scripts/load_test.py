"""Run k6 locally and save a report based on actual measurements."""
import argparse
import json
import math
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "logs" / "load"
PROMETHEUS = "http://127.0.0.1:9090"


def query(expression, end=None):
    params = {"query": expression}
    if end is not None:
        params["time"] = end
    with urlopen(f"{PROMETHEUS}/api/v1/query?{urlencode(params)}", timeout=10) as response:
        data = json.load(response)
    if data["status"] != "success":
        raise RuntimeError(data)
    rows = data["data"]["result"]
    if not rows:
        return None
    value = float(rows[0]["value"][1])
    return value if math.isfinite(value) else None


def iso(timestamp):
    return datetime.fromtimestamp(timestamp, timezone.utc).isoformat(timespec="seconds")


def run(args):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", args.name):
        raise ValueError("Run name: use letters, digits, _ or -")
    if not (ROOT / "load/item_ids.json").exists():
        raise RuntimeError("Run python -m scripts.seed first")
    if query('max(up{job="api"})') != 1:
        raise RuntimeError("API target is not UP in Prometheus")
    with urlopen("http://127.0.0.1:8000/health/ready", timeout=3) as response:
        if json.load(response)["status"] != "ok":
            raise RuntimeError("Both PostgreSQL and Redis must be ready for the performance run")
    RESULTS.mkdir(parents=True, exist_ok=True)
    summary = RESULTS / f"{args.name}.json"
    measured = RESULTS / f"{args.name}.report.json"
    summary.unlink(missing_ok=True)
    measured.unlink(missing_ok=True)
    if args.cold:
        subprocess.run(["docker", "compose", "exec", "-T", "redis", "redis-cli", "FLUSHALL"], cwd=ROOT, check=True)
    start = time.time()
    # Нужен хотя бы один scrape до начала нагрузки и один после ее окончания.
    time.sleep(6)
    command = ["docker", "compose", "run", "--rm", "-e", f"RATE={args.rate}",
               "-e", f"DURATION={args.duration}", "-e", f"RUN_NAME={args.name}"]
    if args.pre_allocated_vus is not None:
        command.extend(["-e", f"PRE_ALLOCATED_VUS={args.pre_allocated_vus}"])
    if args.max_vus is not None:
        command.extend(["-e", f"MAX_VUS={args.max_vus}"])
    code = subprocess.run(command + ["k6", "run", "/scripts/k6.js"], cwd=ROOT).returncode
    if code not in (0, 99) or not summary.exists():
        raise RuntimeError(f"k6 did not produce a summary (exit code {code})")
    time.sleep(6)
    end = time.time()
    window = f"{math.ceil(end - start)}s"
    hit = f'sum(increase(cache_requests_total{{job="api",result="hit"}}[{window}]))'
    reads = f'sum(increase(cache_requests_total{{job="api",result=~"hit|miss"}}[{window}]))'
    data = json.loads(summary.read_text(encoding="utf-8"))
    if not data.get("requests") or data.get("availability") is None:
        raise RuntimeError("No valid request measurements in the k6 summary")
    simple = 'job="api",method="GET",path="/simple_predict"'
    data.update(
        name=args.name, cache_state="cold" if args.cold else "warm/unchanged",
        start=iso(start), end=iso(end), exit_code=code,
        cache_hit_ratio=query(f"{hit} / {reads}", end),
        prom_availability=query(
            f'1 - sum(increase(http_requests_total{{{simple},status=~"5.."}}[{window}])) / '
            f'sum(increase(http_requests_total{{{simple}}}[{window}]))', end,
        ),
        prom_fast_ratio=query(
            f'sum(increase(http_request_duration_seconds_bucket{{{simple},le="0.5"}}[{window}])) / '
            f'sum(increase(http_request_duration_seconds_count{{{simple}}}[{window}]))', end,
        ),
        pool_peak=query(f'max(max_over_time(db_pool_in_use{{job="api"}}[{window}]))', end),
        acquire_p95=query(
            f'histogram_quantile(0.95, sum by (le) (increase(db_pool_acquire_seconds_bucket{{job="api"}}[{window}])))', end,
        ),
        cpu_peak=query(f'max_over_time((sum(rate(app_cpu_seconds_total{{job="api"}}[30s])))[{window}:5s])', end),
        model_peak=query(f'max(max_over_time(model_in_flight{{job="api"}}[{window}]))', end),
    )
    if data["cache_hit_ratio"] is None:
        raise RuntimeError("Prometheus has no cache data for the run; check the target and dashboard")
    measured.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(data, ensure_ascii=False, indent=2))
    print(f"Grafana range (UTC): {data['start']} - {data['end']}")
    print(f"Saved {measured}")


def fmt(value, percent=False):
    if value is None:
        return "n/a"
    return f"{100 * value:.2f}%" if percent else f"{value:.2f}"


def replace_section(path, name, text):
    original = path.read_text(encoding="utf-8")
    start, end = f"<!-- {name}:start -->", f"<!-- {name}:end -->"
    before, rest = original.split(start, 1)
    _, after = rest.split(end, 1)
    path.write_text(f"{before}{start}\n{text.strip()}\n{end}{after}", encoding="utf-8")


def report():
    rows = [json.loads(p.read_text(encoding="utf-8")) for p in RESULTS.glob("*.report.json")]
    if not rows:
        raise RuntimeError("No runs in logs/load")
    rows.sort(key=lambda r: (r["rate"], r["start"]))
    lines = [
        "RPS и задержка измерены k6; доля попаданий и SLI на сервере взяты из Prometheus за интервал прогона.",
        "", "| Прогон | RATE | RPS | p50, мс | p95, мс | p99, мс | Ошибки | Cache hit | SLI доступности API | SLI задержки API | Dropped |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in rows:
        values = [r["name"], str(r["rate"]), fmt(r["actual_rps"]), fmt(r.get("p50_ms")), fmt(r.get("p95_ms")),
                  fmt(r.get("p99_ms")), fmt(1-r["availability"], True), fmt(r["cache_hit_ratio"], True),
                  fmt(r["prom_availability"], True), fmt(r["prom_fast_ratio"], True), str(r["dropped"])]
        lines.append("| " + " | ".join(values) + " |")
    lines += ["", "| Прогон | UTC от | UTC до | Пик соединений (из 10) | p95 ожидания БД, с | Пик CPU, ядра | Пик вызовов модели |",
              "|---|---|---|---:|---:|---:|---:|"]
    for r in rows:
        values = [r["name"], r["start"], r["end"], fmt(r["pool_peak"]), fmt(r["acquire_p95"]), fmt(r["cpu_peak"]), fmt(r["model_peak"])]
        lines.append("| " + " | ".join(values) + " |")
    lines += ["", "Пики оценены по scrape с шагом 5 секунд. Отсутствие сэмпла с 10 соединениями не исключает коротких всплесков."]
    valid = [r for r in rows if r["dropped"] == 0 and not r["unexpected_4xx"] and r["prom_fast_ratio"] is not None and r["prom_availability"] is not None]
    good = [r for r in valid if r["availability"] >= .995 and r["fast_ratio"] >= .99 and r["prom_availability"] >= .995 and r["prom_fast_ratio"] >= .99]
    bad = [r for r in valid if r not in good]
    lines.append("")
    if good:
        best = max(good, key=lambda r: r["rate"])
        lines.append(f"Наибольший проверенный RATE, при котором оба SLO выполняются: {best['rate']} (фактический RPS {fmt(best['actual_rps'])}, {best['name']}).")
    if bad:
        first = min(bad, key=lambda r: r["rate"])
        lines.append(f"Первый измеренный прогон с нарушением SLO: {first['name']}, RATE {first['rate']}, фактический RPS {fmt(first['actual_rps'])}.")
    else:
        lines.append("На проверенных прогонах с достаточным числом VU нарушение SLO пока не найдено. Нужно увеличить RATE.")
    if any(r["dropped"] for r in rows):
        lines.append("Прогоны с dropped iterations не используются для оценки предела сервиса: k6 не смог поддержать заданную интенсивность.")
    # Сравниваем холодный и теплый прогоны только при одинаковом RATE.
    for cold in (r for r in rows if r["cache_state"] == "cold"):
        warm = next((r for r in rows if r["rate"] == cold["rate"] and r["name"].startswith("warm") and r["start"] >= cold["end"]), None)
        if warm:
            lines += ["", f"Холодный и теплый прогоны при RATE={cold['rate']}: p95 {fmt(cold.get('p95_ms'))} и {fmt(warm.get('p95_ms'))} мс; cache hit ratio {fmt(cold['cache_hit_ratio'], True)} и {fmt(warm['cache_hit_ratio'], True)}."]
            break
    replace_section(ROOT / "README.md", "hw6-results", "\n".join(lines))
    baseline = min(good or valid or rows, key=lambda r: r["rate"])
    rps = baseline["actual_rps"]
    total = rps * 30 * 24 * 3600
    replace_section(ROOT / "SLO.md", "load-budget", f"""
Базовый измеренный прогон: `{baseline['name']}`, RATE={baseline['rate']}, фактический RPS={fmt(rps)}.
При таком постоянном трафике за 30 дней получится около {round(total)} запросов.
Бюджет доступности: {math.floor(total * .005)} ответов 5xx; бюджет задержки: {math.floor(total * .01)} медленных ответов.
В этом прогоне p99 по k6 составил {fmt(baseline.get('p99_ms'))} мс, доля быстрых ответов по Prometheus {fmt(baseline['prom_fast_ratio'], True)}.
{"Порог 500 мс оставляем: базовый прогон укладывается в оба SLO." if baseline in good else "Базовый прогон не подтвердил оба SLO. Нужно проверить настройки и обосновать порог по результатам измерений."}
""")
    readme = ROOT / "README.md"
    if (ROOT / "docs/hw6-alert.png").is_file():
        replace_section(readme, "hw6-alert-evidence", "![Алерт в состоянии firing](docs/hw6-alert.png)")
    if all((ROOT / path).is_file() for path in ("docs/hw6-dashboard.png", "docs/hw6-saturation.png")):
        replace_section(readme, "hw6-dashboard-evidence", "![Дашборд при нагрузке](docs/hw6-dashboard.png)\n\n![График насыщения](docs/hw6-saturation.png)")
    print("Updated README.md and SLO.md with measured results")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name")
    parser.add_argument("--rate", type=int, default=30)
    parser.add_argument("--duration", default="90s")
    parser.add_argument("--cold", action="store_true", help="FLUSHALL only in the local project's Redis")
    parser.add_argument("--pre-allocated-vus", type=int)
    parser.add_argument("--max-vus", type=int)
    parser.add_argument("--report", action="store_true")
    args = parser.parse_args()
    if args.report:
        report()
    else:
        if not args.name or args.rate <= 0:
            parser.error("--name and a positive --rate are required")
        run(args)


if __name__ == "__main__":
    main()
