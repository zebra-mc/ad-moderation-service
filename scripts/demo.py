"""Живая проверка на локальном стенде. С флагом --record сохраняется видео браузера."""
import argparse
import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from uuid import uuid4

import httpx
from aiokafka import AIOKafkaConsumer
from prometheus_client.parser import text_string_to_metric_families

from clients.redis import create_client
from scripts.load_test import PROMETHEUS, ROOT, replace_section
from scripts.trace_demo import API, find_logs, save_trace
from settings import CACHE_PREFIX, KAFKA_BOOTSTRAP, LOGS_DIR, MODERATION_TOPIC, REDIS_URL

GRAFANA = "http://127.0.0.1:3000"
DASHBOARD = GRAFANA + "/d/moderation/moderation-service?from=now-2m&to=now&refresh=5s&kiosk"
VIDEO = ROOT / "docs/demo.webm"


@contextmanager
def processes(running=False, *, env=None):
    children = []
    try:
        if not running:
            flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
            for module in ("scripts.run_api", "jobs.outbox_relay", "jobs.moderation_worker"):
                child = subprocess.Popen([sys.executable, "-m", module], cwd=ROOT, creationflags=flags, env=env)
                children.append(child)
        yield children
    finally:
        for child in reversed(children):
            if child.poll() is None:
                try:
                    child.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT)
                    child.wait(timeout=30)
                except (OSError, subprocess.TimeoutExpired):
                    child.terminate()
                    child.wait(timeout=5)


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


async def prom(client, expr):
    reply = await client.get(PROMETHEUS + "/api/v1/query", params={"query": expr})
    return reply.raise_for_status().json()["data"]["result"]


async def wait_ready(client, children):
    last = "starting"
    for _ in range(45):
        if any(child.poll() is not None for child in children):
            raise RuntimeError("Process exited. Check logs and ports 8000, 8001 and 8002.")
        try:
            ready = (await client.get("/health/ready")).raise_for_status().json()
            targets = await prom(client, 'up{job=~"api|worker|relay"}')
            up = {row["metric"]["job"] for row in targets if row["value"][1] == "1"}
            dashboard = await client.get(GRAFANA + "/api/dashboards/uid/moderation")
            if ready["status"] == "ok" and up == {"api", "worker", "relay"} and dashboard.is_success:
                return
            last = f"{ready}, targets UP: {up}, Grafana: {dashboard.status_code}"
        except httpx.HTTPError as error:
            last = str(error)
        await asyncio.sleep(1)
    raise RuntimeError(f"Local services are not ready: {last}")


async def counters(client):
    text = (await client.get("/metrics")).raise_for_status().text
    return {s.labels["result"]: int(s.value) for family in text_string_to_metric_families(text)
            for s in family.samples if s.name == "cache_requests_total"}


async def show(page, title, lines, seconds):
    text = "\n".join(lines)
    print(f"\n{title}\n{text}", flush=True)
    if page is not None:
        await page.evaluate("""([title, text]) => {
            document.querySelector("h1").textContent = title
            document.querySelector("pre").textContent = text
        }""", [title, text])
        await asyncio.sleep(seconds)


async def cache_demo(client, page, item):
    key = f"{CACHE_PREFIX}:item:{item}"
    path = f"/simple_predict?item_id={item}"
    async with create_client(REDIS_URL) as redis:
        await redis.delete(key, f"{CACHE_PREFIX}:fill:item:{item}")
        start = await counters(client)
        lines = [f"GET {path}", ""]
        for kind in ("miss", "hit"):
            response = (await client.get(path)).raise_for_status()
            stored = await redis.get(key)
            ttl = await redis.ttl(key)
            current = await counters(client)
            require(current[kind] > start[kind], f"Missing cache {kind} in /metrics")
            require(stored is not None and json.loads(stored) == response.json() and ttl > 0, "Invalid Redis value")
            lines += [f"HTTP {response.status_code}    {response.text}    {response.elapsed.total_seconds()*1000:.1f} ms",
                      f"GET {key}    {stored}    TTL {ttl} s",
                      f"cache_requests_total    miss +{current['miss']-start['miss']}    hit +{current['hit']-start['hit']}", ""]
            title = "Первый запрос. Результат записан в Redis" if kind == "miss" else "Повторный запрос. Сработал кэш"
            await show(page, title, lines, 8)
    return response.json()


async def check_task(client, page, item, expected):
    trace = str(uuid4())
    # Читаем с конца топика, без участия в группе воркера и без коммита offset.
    async with AIOKafkaConsumer(
        MODERATION_TOPIC, bootstrap_servers=KAFKA_BOOTSTRAP, group_id=None, enable_auto_commit=False,
    ) as reader:
        partitions = reader.assignment()
        require(partitions, "No partitions assigned for the demonstration")
        for partition, offset in (await reader.end_offsets(partitions)).items():
            reader.seek(partition, offset)
        response = await client.post("/async_predict", json={"item_id": item}, headers={"X-Request-ID": trace})
        require(response.status_code == 202 and response.headers.get("X-Request-ID") == trace, response.text)
        task = response.json()
        task_id = task["task_id"]
        await show(page, "API принял задачу", ["POST /async_predict", f"X-Request-ID: {trace}",
                   json.dumps({"item_id": item}), "", "HTTP 202", response.text], 8)
        async with asyncio.timeout(15):
            async for msg in reader:
                if dict(msg.headers).get("trace_id") == trace.encode():
                    break
        event = json.loads(msg.value)
        require(event["task_id"] == task_id and event["item_id"] == item and msg.key == str(item).encode(),
                "Wrong Kafka event")
        await show(page, "Сообщение в Redpanda", [
            f"{msg.topic}    partition {msg.partition}    offset {msg.offset}    key {msg.key.decode()}",
            f"trace_id: {trace}", "", json.dumps(event, indent=2)], 10)

    path = f"/moderation_result/{task_id}"
    for _ in range(60):
        result = (await client.get(path)).raise_for_status().json()
        require(result["status"] != "failed", str(result))
        if result["status"] == "completed":
            logs = {name: find_logs(name, trace) for name in ("api", "relay", "worker")}
            if all(logs.values()) and any("Committed " in line for line in logs["worker"]):
                break
        await asyncio.sleep(0.5)
    else:
        raise RuntimeError(f"Missing task result or commit for {trace}")
    require(result["task_id"] == task_id and result["is_violation"] is expected, str(result))
    for process, match in (("api", event["event_id"]), ("api", "POST /async_predict -> 202"),
                           ("relay", event["event_id"]),
                           ("worker", f"Task {task_id} completed"),
                           ("worker", f"Committed {msg.topic}:{msg.partition} offset {msg.offset + 1}")):
        require(any(match in line for line in logs[process]), f"Missing {process} log: {match}")
    messages = [f"{name:7} {json.loads(line)['message']}" for name in logs for line in logs[name]]
    await show(page, "Один trace_id в трех процессах", [trace, "", *messages], 11)
    await show(page, "Результат воркера", [f"GET {path}", "HTTP 200", "", json.dumps(result, indent=2)], 8)
    return trace, item, task, result, logs


async def demonstrate(client, page=None):
    item = int(json.loads((ROOT / "load/item_ids.json").read_text(encoding="utf-8"))[0])
    prediction = await cache_demo(client, page, item)
    evidence = await check_task(client, page, item, prediction)
    # Небольшой поток запросов, чтобы на коротком интервале были видны графики.
    for _ in range(12):
        (await client.get("/simple_predict", params={"item_id": item})).raise_for_status()
        await asyncio.sleep(0.2)
    await asyncio.sleep(6)
    metrics = ['http_requests_total{job="api",path="/simple_predict",status="200"}',
               'cache_requests_total{job="api",result="hit"}',
               'moderation_messages_total{job="worker",status="completed"}',
               'outbox_unpublished{job="relay"}']
    lines = []
    for query in metrics:
        rows = await prom(client, query)
        require(rows, f"No Prometheus data for {query}")
        value = rows[0]["value"][1]
        if not query.startswith("outbox_unpublished"):
            require(float(value) > 0, query)
        lines.extend([query, f"  {value}"])
    await show(page, "Prometheus   /api/v1/query", lines, 10)
    if page is not None:
        await page.goto(DASHBOARD, wait_until="domcontentloaded", timeout=15000)
        await page.get_by_text("RPS by path", exact=True).first.wait_for(timeout=15000)
        await asyncio.sleep(9)
        await page.mouse.move(1100, 600)
        await page.mouse.wheel(0, 880)
        await asyncio.sleep(7)
    return evidence


async def record(client):
    from playwright.async_api import async_playwright

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        size = {"width": 1440, "height": 900}
        context = await browser.new_context(viewport=size, record_video_dir=LOGS_DIR, record_video_size=size)
        try:
            page = await context.new_page()
            await page.set_content("""
                <meta charset="utf-8"><style>
                body {background:#101820;color:#f0f3f5;margin:82px 76px;font:24px Segoe UI,sans-serif}
                header {color:#58d4bd;font-weight:600;letter-spacing:2px}
                h1 {font-size:44px;margin:42px 0}
                pre {font:25px/1.6 Consolas,monospace;white-space:pre-wrap;overflow-wrap:anywhere}
                </style><header>СЕРВИС МОДЕРАЦИИ ОБЪЯВЛЕНИЙ</header><h1></h1><pre></pre>""")
            started = time.monotonic()
            evidence = await demonstrate(client, page)
            require(60 <= time.monotonic() - started <= 118, "Repeat recording to fit the 1-2 minute limit")
        finally:
            await context.close()
        video = await page.video.path()
        await browser.close()
        require(0 < video.stat().st_size < 100 * 1024**2, "Check the WebM file size")
        video.replace(VIDEO)
        print(f"Saved {VIDEO}")
        return evidence


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--record", action="store_true", help="Record a WebM screencast using Playwright")
    parser.add_argument("--running", action="store_true", help="Use already running API, relay and worker")
    return parser.parse_args()


async def main(args):
    if args.record:
        from importlib.util import find_spec

        if not find_spec("playwright"):
            raise SystemExit("Install Playwright and Chromium as described in README.md")
    if not (ROOT / "load/item_ids.json").is_file():
        raise SystemExit("Run python -m scripts.prepare first")
    with processes(args.running) as children:
        async with httpx.AsyncClient(base_url=API, timeout=6, trust_env=False) as client:
            await wait_ready(client, children)
            evidence = await record(client) if args.record else await demonstrate(client)
            save_trace(*evidence)
            if args.record:
                replace_section(ROOT / "README.md", "demo", "[Скринкаст сервиса](docs/demo.webm)")
    print("OK")


if __name__ == "__main__":
    asyncio.run(main(parse_args()))
