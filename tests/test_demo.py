import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from scripts import benchmark, demo, load_test
from settings import MODERATION_TOPIC


@pytest.mark.asyncio
async def test_demo_matches_task_to_kafka_and_commit(monkeypatch):
    trace = "test-run"
    event = {"task_id": 41, "item_id": 9, "event_id": "event-41"}
    msg = SimpleNamespace(
        headers=[("trace_id", trace.encode())], value=json.dumps(event).encode(),
        key=b"9", topic=MODERATION_TOPIC, partition=1, offset=13,
    )
    reader = AsyncMock()
    reader.__aenter__.return_value = reader
    reader.assignment = Mock(return_value={"partition"})
    reader.end_offsets.return_value = {"partition": 13}
    reader.seek = Mock()
    reader.__aiter__.return_value = [SimpleNamespace(headers=[]), msg]
    consumer = Mock(return_value=reader)
    monkeypatch.setattr(demo, "AIOKafkaConsumer", consumer)
    monkeypatch.setattr(demo, "uuid4", lambda: trace)
    messages = {
        "api": ["Task 41 created, event event-41", "POST /async_predict -> 202"],
        "relay": ["Event event-41 sent to moderation.requests"],
        "worker": ["Task 41 completed", f"Committed {MODERATION_TOPIC}:1 offset 14"],
    }

    def logs(name, request_id):
        assert request_id == trace
        return [json.dumps({"message": text, "trace_id": trace}) for text in messages[name]]

    def respond(request):
        if request.method == "POST":
            assert request.url.path == "/async_predict"
            assert request.headers["X-Request-ID"] == trace
            assert json.loads(request.content) == {"item_id": 9}
            return httpx.Response(202, headers={"X-Request-ID": trace}, json={"task_id": 41, "status": "pending"})
        assert request.url.path == "/moderation_result/41"
        return httpx.Response(200, json={"task_id": 41, "status": "completed", "is_violation": False})

    monkeypatch.setattr(demo, "find_logs", logs)
    async with httpx.AsyncClient(base_url=demo.API, transport=httpx.MockTransport(respond)) as client:
        evidence = await demo.check_task(client, None, 9, False)
    assert evidence[:2] == (trace, 9)
    assert evidence[3]["status"] == "completed"
    assert consumer.call_args.kwargs["group_id"] is None
    assert consumer.call_args.kwargs["enable_auto_commit"] is False
    reader.seek.assert_called_once_with("partition", 13)
    reader.commit.assert_not_awaited()


def test_benchmark_uses_only_cold_runs_for_limit():
    def row(rate, name, cold, fast):
        return dict(rate=rate, actual_rps=rate, name=name, start="2026-12-01", end="2026-12-01",
                    cache_state="cold" if cold else "warm/unchanged", availability=1, fast_ratio=fast,
                    prom_availability=1, prom_fast_ratio=fast, dropped=0, unexpected_4xx=0,
                    cache_hit_ratio=.5, pool_peak=5, cpu_peak=.8, acquire_p95=.01, model_peak=3)

    rows = [row(100, "cold-100", True, 1), row(200, "cold-200", True, .95),
            row(200, "warm-200", False, 1)]
    text = "\n".join(load_test.measurements(rows))
    assert "составил 100" in text
    assert "cold-200, RATE 200" in text
    assert "200 RPS" in benchmark.conclusions(rows)[-1]


def test_transport_errors_are_not_a_server_limit():
    cold = dict(rate=30, actual_rps=29, name="cold-30", start="10:00", end="10:02",
                cache_state="cold", availability=.94, fast_ratio=.94, transport_errors=162,
                http_5xx=0, prom_availability=1, prom_fast_ratio=1, dropped=0, unexpected_4xx=0,
                cache_hit_ratio=.6, pool_peak=1, cpu_peak=.2, acquire_p95=.001, model_peak=3)
    warm = dict(cold, name="warm-30", cache_state="warm/unchanged", start="10:02", end="10:04")
    high = dict(cold, name="cold-500", rate=500, actual_rps=500, availability=.997,
                fast_ratio=.994, http_5xx=115, transport_errors=0)
    text = "\n".join(load_test.measurements([high, cold, warm]))
    assert "составил 500" in text
    assert "Верхняя граница производительности пока не установлена" in text
    assert "Порог нарушен" not in text
    assert "на холодном и теплом кэше" not in text
    assert "162" in text and "115" in text
    assert benchmark.conclusions([cold, warm, high]) == []


def test_benchmark_vus_follow_the_load():
    assert benchmark.run_options(30, False).pre_allocated_vus is None
    assert benchmark.run_options(100, True).max_vus is None
    assert benchmark.run_options(300, True).pre_allocated_vus == 400
    assert benchmark.run_options(800, True).max_vus == 1600


def test_server_failure_with_transport_errors():
    low = dict(rate=500, actual_rps=499.98, name="final-cold-500", start="10:00", end="10:02",
               cache_state="cold", availability=.9978, fast_ratio=.9941, transport_errors=0,
               http_5xx=98, prom_availability=.9979, prom_fast_ratio=.996, dropped=0, unexpected_4xx=0,
               cache_hit_ratio=.97, pool_peak=10, cpu_peak=1.11, acquire_p95=.4485, model_peak=37)
    high = dict(low, rate=600, actual_rps=599.91, name="final-cold-600", start="10:02", end="10:04",
                availability=.9946, fast_ratio=.9559, transport_errors=21, http_5xx=273,
                prom_availability=.99494, prom_fast_ratio=.9664, acquire_p95=.61985)
    rows = [low, high, dict(high, rate=700, name="final-cold-700", dropped=5268)]
    text = "\n".join(load_test.measurements(rows))
    assert "составил 500" in text
    assert "Порог нарушен в прогоне final-cold-600" in text
    assert "доступность по Prometheus" in text
    assert "доля быстрых ответов по Prometheus" in text
    assert "доступность по k6" not in text
    assert "99.49%" in text and "96.64%" in text
    assert "Верхняя граница производительности пока не установлена" not in text
    assert "с 500 до 600 RPS" in benchmark.conclusions(rows)[-1]


@pytest.mark.parametrize("changes, expected", [
    ({"prom_availability": .994}, True),
    ({"prom_fast_ratio": .989}, True),
    ({"prom_availability": .995, "prom_fast_ratio": .99}, False),
    ({"prom_fast_ratio": .95, "unexpected_4xx": .02}, False),
    ({"prom_fast_ratio": .95, "dropped": 1}, False),
    ({"prom_fast_ratio": .95, "prom_availability": None}, False),
    ({"prom_fast_ratio": .95, "transport_errors": 1000}, False),
])
def test_transport_errors_require_server_evidence(changes, expected):
    row = dict(requests=1000, transport_errors=10, dropped=0, unexpected_4xx=0,
               availability=.99, fast_ratio=.98, prom_availability=1, prom_fast_ratio=1)
    row.update(changes)
    assert load_test.comparable(row, for_limit=True) is expected
    assert not load_test.comparable(row)
    assert not load_test.meets_targets(row)


def test_clear_load_cache_uses_only_seed_keys(tmp_path, monkeypatch):
    from redis import Redis
    from settings import CACHE_PREFIX

    (tmp_path / "load").mkdir()
    (tmp_path / "load/item_ids.json").write_text('["53", "61"]', encoding="utf-8")
    monkeypatch.setattr(load_test, "ROOT", tmp_path)
    redis = Mock()
    connection = Mock(__enter__=Mock(return_value=redis), __exit__=Mock(return_value=False))
    monkeypatch.setattr(Redis, "from_url", Mock(return_value=connection))
    load_test.clear_load_cache()
    redis.delete.assert_called_once_with(
        f"{CACHE_PREFIX}:item:53", f"{CACHE_PREFIX}:fill:item:53",
        f"{CACHE_PREFIX}:item:61", f"{CACHE_PREFIX}:fill:item:61",
    )
