import argparse
import json
import math
import subprocess
import time
from urllib.request import urlopen

from prometheus_client.parser import text_string_to_metric_families

from scripts.load_test import ROOT, RESULTS, fmt, iso, query, replace_section

API = "http://127.0.0.1:8000"


def api_metrics():
    with urlopen(f"{API}/metrics", timeout=3) as response:
        text = response.read().decode()
    return {
        sample.name: sample.value
        for family in text_string_to_metric_families(text)
        for sample in family.samples if not sample.labels
    }


def recovery_time(data):
    # Окно считаем нормальным, если оба SLO выполнены, нагрузка не потеряна
    # и все следующие окна тоже нормальные. Точность оценки 10 секунд.
    if data["dropped"]:
        return None
    windows = data["recovery_windows"]
    if len(windows) != data["recovery_seconds"] // 10:
        return None
    expected = data["recovery_rate"] * 10
    for i, window in enumerate(windows):
        if all(w["requests"] >= expected * .95 and w["success_ratio"] is not None
               and w["success_ratio"] >= .995 and w["fast_ratio"] is not None
               and w["fast_ratio"] >= .99 for w in windows[i:]):
            return window["to_s"]
    return None


def run(args):
    if not (ROOT / "load/item_ids.json").exists():
        raise RuntimeError("Run python -m scripts.seed first")
    if query('max(up{job="api"})') != 1:
        raise RuntimeError("API target is not UP in Prometheus")
    with urlopen(f"{API}/health/ready", timeout=3) as response:
        if json.load(response)["status"] != "ok":
            raise RuntimeError("PostgreSQL and Redis must be ready")
    if api_metrics().get("model_concurrency_limit") != args.limit:
        raise RuntimeError("Restart API with the requested MODEL_MAX_CONCURRENCY")

    RESULTS.mkdir(parents=True, exist_ok=True)
    name = "bonus-unlimited" if args.limit == 0 else "bonus-limited"
    summary = RESULTS / f"{name}.json"
    report_path = RESULTS / f"{name}.bulkhead.json"
    summary.unlink(missing_ok=True)
    report_path.unlink(missing_ok=True)
    # Только локальный учебный Redis. Оба прогона начинаются с пустого кэша.
    subprocess.run(["docker", "compose", "exec", "-T", "redis", "redis-cli", "FLUSHALL"], cwd=ROOT, check=True)
    before = api_metrics()["model_rejected_total"]
    start = time.time()
    time.sleep(6)
    command = ["docker", "compose", "run", "--rm", "-e", f"RATE={args.rate}",
               "-e", f"OVERLOAD_S={args.overload_seconds}", "-e", f"RUN_NAME={name}",
               "-e", f"PRE_ALLOCATED_VUS={args.pre_allocated_vus}", "-e", f"MAX_VUS={args.max_vus}",
               "k6", "run", "/scripts/bulkhead.js"]
    code = subprocess.run(command, cwd=ROOT).returncode
    if code not in (0, 99) or not summary.exists():
        raise RuntimeError(f"k6 did not produce a summary (exit code {code})")
    time.sleep(6)
    end = time.time()
    data = json.loads(summary.read_text(encoding="utf-8"))
    after = api_metrics()
    if after.get("model_concurrency_limit") != args.limit or after["model_rejected_total"] < before:
        raise RuntimeError("API configuration or counters changed during the run")
    if not all(data[p]["requests"] for p in ("overload", "recovery")):
        raise RuntimeError("No valid request measurements")
    window = f"{math.ceil(end - start)}s"
    data.update(limit=args.limit, start=iso(start), end=iso(end), exit_code=code,
                pre_allocated_vus=args.pre_allocated_vus, max_vus=args.max_vus,
                model_rejected_total_delta=after["model_rejected_total"] - before,
                model_peak=query(f'max(max_over_time(model_in_flight{{job="api"}}[{window}]))', end))
    data["recovery_within_s"] = recovery_time(data)
    report_path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(data, indent=2))
    print(f"Grafana range (UTC): {data['start']} - {data['end']}")
    print(f"Saved {report_path}")


def recovery_label(row):
    seconds = row["recovery_within_s"]
    return f"до {seconds} с" if seconds is not None else "не подтверждено за 60 с"


def report():
    rows = [json.loads((RESULTS / f"bonus-{name}.bulkhead.json").read_text(encoding="utf-8"))
            for name in ("unlimited", "limited")]
    baseline, limited = rows
    fields = ("rate", "overload_seconds", "recovery_rate", "recovery_seconds",
              "pre_allocated_vus", "max_vus")
    if baseline["limit"] != 0 or limited["limit"] <= 0 or any(baseline[k] != limited[k] for k in fields):
        raise RuntimeError("Compare runs with the same load and VU settings, one with the limit and one without")
    if any(r["dropped"] for r in rows):
        raise RuntimeError("Dropped iterations: repeat both runs with more VUs")
    for r in rows:
        if r["overload"]["requests"] < r["rate"] * r["overload_seconds"] * .98:
            raise RuntimeError("Incomplete overload: repeat the run")
        if r["recovery"]["requests"] < r["recovery_rate"] * r["recovery_seconds"] * .98:
            raise RuntimeError("Incomplete recovery: repeat the run")
    lines = [f"Оба прогона: холодный Redis, RATE={baseline['rate']} в течение {baseline['overload_seconds']} с, "
             f"затем RATE={baseline['recovery_rate']} в течение {baseline['recovery_seconds']} с.",
             "", "| Лимит | RPS перегрузки | p99 успешных, мс | Ошибки | Отказов bulkhead (HTTP) | Пик модели | Восстановление |",
             "|---|---:|---:|---:|---:|---:|---|"]
    for r in rows:
        o = r["overload"]
        lines.append(f"| {r['limit'] or 'без ограничения'} | {fmt(o['rps'])} | {fmt(o['success_p99_ms'])} | "
                     f"{fmt(1-o['success_ratio'], True)} | {o['rejected']} | {fmt(r['model_peak'])} | {recovery_label(r)} |")
    lines += ["", "| Лимит | RPS восстановления | p99 успешных, мс | Ошибки | Отказов bulkhead (HTTP) |",
              "|---|---:|---:|---:|---:|"]
    for r in rows:
        o = r["recovery"]
        lines.append(f"| {r['limit'] or 'без ограничения'} | {fmt(o['rps'])} | {fmt(o['success_p99_ms'])} | "
                     f"{fmt(1-o['success_ratio'], True)} | {o['rejected']} |")
    lines += ["", "Доля успешных / доля быстрых ответов после снижения RATE (окна по 10 с):", "",
              "| Окно, с | Без ограничения | С ограничением |", "|---|---|---|"]
    for a, b in zip(baseline["recovery_windows"], limited["recovery_windows"]):
        def ratios(w):
            return f"{fmt(w['success_ratio'], True)} / {fmt(w['fast_ratio'], True)} ({w['requests']} запросов)"
        lines.append(f"| {a['from_s']}-{a['to_s']} | {ratios(a)} | {ratios(b)} |")
    a, b = baseline["overload"], limited["overload"]
    lines += ["", f"p99 успешных запросов изменился с {fmt(a['success_p99_ms'])} до {fmt(b['success_p99_ms'])} мс, "
              f"доля ошибок с {fmt(1-a['success_ratio'], True)} до {fmt(1-b['success_ratio'], True)}. "
              f"Восстановление без ограничения: {recovery_label(baseline)}, с ограничением: {recovery_label(limited)}. "
              f"Счетчик `model_rejected_total` за оба этапа вырос на {int(baseline['model_rejected_total_delta'])} "
              f"и {int(limited['model_rejected_total_delta'])} соответственно. "
              "Отказы bulkhead входят в долю ошибок. Даже с ограничением модели запросы могут упереться в PostgreSQL или CPU.",
              "", "Интервалы в UTC:"]
    for r in rows:
        lines.append(f"- {r['limit'] or 'без ограничения'}: {r['start']} - {r['end']}")
    replace_section(ROOT / "README.md", "hw6-bulkhead-results", "\n".join(lines))
    print("Updated bulkhead results in README.md")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int)
    parser.add_argument("--rate", type=int, default=400)
    parser.add_argument("--overload-seconds", type=int, default=90)
    parser.add_argument("--pre-allocated-vus", type=int, default=600)
    parser.add_argument("--max-vus", type=int, default=1200)
    parser.add_argument("--report", action="store_true")
    args = parser.parse_args()
    if args.report:
        report()
    elif args.limit is None or args.limit < 0 or args.rate <= 300 or args.overload_seconds <= 0 or not 0 < args.pre_allocated_vus <= args.max_vus:
        parser.error("Specify --limit >= 0, --rate > 300, positive duration and valid VU bounds")
    else:
        run(args)


if __name__ == "__main__":
    main()
