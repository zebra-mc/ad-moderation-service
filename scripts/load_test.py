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


def clear_load_cache():
    from redis import Redis
    from settings import CACHE_PREFIX, REDIS_URL

    ids = json.loads((ROOT / "load/item_ids.json").read_text(encoding="utf-8"))
    keys = [f"{CACHE_PREFIX}:{prefix}item:{int(i)}" for i in ids for prefix in ("", "fill:")]
    if keys:
        with Redis.from_url(REDIS_URL, socket_timeout=5, socket_connect_timeout=2) as redis:
            redis.delete(*keys)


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
        clear_load_cache()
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
    return data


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


def missed_targets(row):
    sources = [("Prometheus", "prom_")]
    if not row.get("transport_errors"):
        sources.append(("k6", ""))
    failed = []
    for source, prefix in sources:
        if row[prefix + "availability"] < .995:
            failed.append(f"доступность по {source}")
        if row[prefix + "fast_ratio"] < .99:
            failed.append(f"доля быстрых ответов по {source}")
    return failed


def comparable(row, *, for_limit=False):
    if (row["dropped"] or row["unexpected_4xx"]
            or row["prom_fast_ratio"] is None or row["prom_availability"] is None):
        return False
    if row.get("transport_errors"):
        if row.get("requests") == row["transport_errors"]:
            return False
        # При потерях на стороне клиента проверяем нарушение по метрикам сервера.
        return for_limit and bool(missed_targets(row))
    return True


def meets_targets(row):
    return comparable(row) and not missed_targets(row)


def measurements(rows):
    rows = sorted(rows, key=lambda r: (r["rate"], r["start"]))
    lines = [
        "RPS и задержки измерены в k6. Ошибки включают 5xx и запросы без HTTP-ответа. Доля попаданий и SLI сервера взяты из Prometheus.",
        "", "| Прогон | RATE | RPS | p50, мс | p95, мс | p99, мс | Ошибки | До 500 мс (k6) | 5xx, шт. | Без ответа, шт. | Cache hit | SLI доступности API | SLI задержки API | Dropped |",
        "|---|" + "---:|" * 13,
    ]
    for r in rows:
        values = [r["name"], str(r["rate"]), fmt(r["actual_rps"]), fmt(r.get("p50_ms")), fmt(r.get("p95_ms")),
                  fmt(r.get("p99_ms")), fmt(1-r["availability"], True), fmt(r["fast_ratio"], True),
                  str(r.get("http_5xx", "n/a")),
                  str(r.get("transport_errors", "n/a")), fmt(r["cache_hit_ratio"], True),
                  fmt(r["prom_availability"], True), fmt(r["prom_fast_ratio"], True), str(r["dropped"])]
        lines.append("| " + " | ".join(values) + " |")
    lines += ["", "| Прогон | UTC от | UTC до | Пик соединений (из 10) | p95 ожидания БД, мс | Пик CPU, ядра | Пик вызовов модели |",
              "|---|---|---|---:|---:|---:|---:|"]
    for r in rows:
        values = [r["name"], r["start"], r["end"], fmt(r["pool_peak"]), fmt(1000 * r["acquire_p95"] if r["acquire_p95"] is not None else None), fmt(r["cpu_peak"]), fmt(r["model_peak"])]
        lines.append("| " + " | ".join(values) + " |")
    lines += ["", "Prometheus опрашивал API раз в 5 секунд. Краткие пики могли попасть между опросами."]
    if any(r.get("transport_errors") for r in rows):
        lines += ["", "При транспортных ошибках учитываем только нарушения, которые подтверждает Prometheus. "
                  "Такие прогоны не подтверждают выполнение целей и не участвуют в сравнении кэша."]
    excluded = [r["name"] for r in rows if not comparable(r, for_limit=True)]
    if excluded:
        lines += ["", "Из оценки предела исключены прогоны " + ", ".join(excluded) + "."]
    valid = [r for r in rows if comparable(r)]
    cold_runs = [r for r in rows if r["cache_state"] == "cold" and comparable(r, for_limit=True)]
    good = [r for r in cold_runs if meets_targets(r)]
    bad = [r for r in cold_runs if not meets_targets(r)]
    lines.append("")
    if good:
        best = good[-1]
        lines.append(f"Максимальный RATE холодного прогона с выполнением обеих целей составил "
                     f"{best['rate']} (фактический RPS {fmt(best['actual_rps'])}, {best['name']}).")
        if any(r["rate"] <= best["rate"] for r in bad):
            lines.append("На той же или меньшей нагрузке были нарушения. Устойчивая граница не подтверждена.")
        bad = [r for r in bad if r["rate"] > best["rate"]]
        if not bad:
            lines.append("Верхняя граница производительности пока не установлена.")
    else:
        lines.append("В этой серии нет сопоставимого холодного прогона с выполнением обеих целей.")
    if bad:
        first = bad[0]
        lines.append(f"Порог нарушен в прогоне {first['name']}, RATE {first['rate']}, "
                     f"фактический RPS {fmt(first['actual_rps'])}. Ниже цели " +
                     ", ".join(missed_targets(first)) + ".")
        if first.get("transport_errors"):
            lines.append(f"Запросов без HTTP-ответа – {first['transport_errors']}. "
                         f"По данным Prometheus доступность составила {fmt(first['prom_availability'], True)}, "
                         f"доля ответов за 500 мс или быстрее – {fmt(first['prom_fast_ratio'], True)}.")
    for cold in (r for r in valid if r["cache_state"] == "cold"):
        warm = next((r for r in valid if r["rate"] == cold["rate"]
                     and r["cache_state"] != "cold" and r["start"] >= cold["end"]), None)
        if warm:
            lines += ["", f"При {cold['rate']} RPS p95 на холодном и теплом кэше составил "
                      f"{fmt(cold.get('p95_ms'))} и {fmt(warm.get('p95_ms'))} мс соответственно. "
                      f"Доля попаданий составила {fmt(cold['cache_hit_ratio'], True)} и "
                      f"{fmt(warm['cache_hit_ratio'], True)}."]
            break
    return lines


def report():
    rows = [json.loads(p.read_text(encoding="utf-8")) for p in RESULTS.glob("*.report.json")]
    if not rows:
        raise RuntimeError("No runs in logs/load")
    path = RESULTS / "report.md"
    path.write_text("\n".join(measurements(rows)) + "\n", encoding="utf-8")
    print(f"Saved {path}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name")
    parser.add_argument("--rate", type=int, default=30)
    parser.add_argument("--duration", default="90s")
    parser.add_argument("--cold", action="store_true", help="Clear cached predictions for the seed items")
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
