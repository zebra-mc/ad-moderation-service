"""Подготовка локального стенда и проверка проекта из корня репозитория."""
import os
import subprocess
import sys
from pathlib import Path

from settings import MODERATION_DLQ_TOPIC, MODERATION_TOPIC

ROOT = Path(__file__).resolve().parents[1]
TEST_DSN = "dbname=hw_test user=postgres host=127.0.0.1 port=5436 password=postgres"


def run(*args, capture=False):
    print("+", *args, flush=True)
    return subprocess.run(args, cwd=ROOT, check=True, text=True, stdout=subprocess.PIPE if capture else None).stdout


def python(*args):
    run(sys.executable, "-m", *args)


def create_topics():
    rpk = ("docker", "compose", "exec", "-T", "redpanda", "rpk", "topic")
    expected = {MODERATION_TOPIC: 3, MODERATION_DLQ_TOPIC: 1}

    def partitions():
        listing = run(*rpk, "list", capture=True)
        counts = {}
        for line in listing.splitlines():
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                counts[parts[0]] = int(parts[1])
        return counts

    existing = partitions()
    for name, count in expected.items():
        if name not in existing:
            run(*rpk, "create", name, "-p", str(count))
    actual = partitions()
    for name, count in expected.items():
        if actual.get(name, 0) < count:
            raise RuntimeError(f"{name}: expected at least {count} partitions, got {actual.get(name)}")
        print(f"{name}: {actual[name]} partitions")


def main():
    # Этот сценарий предназначен только для локального docker-compose.yml.
    overrides = ("DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP", "TEST_DATABASE_URL", "TEST_REDIS_URL")
    if changed := [key for key in overrides if os.getenv(key)]:
        raise SystemExit("Use a new terminal without connection overrides: " + ", ".join(changed))

    python("pytest", "-q", "-m", "not integration")
    run("docker", "compose", "--profile", "test", "up", "-d", "--wait")
    python("pgmigrate", "-d", "db", "-c", TEST_DSN, "-t", "latest", "migrate")
    for _ in range(2):
        python("pytest", "-q", "-m", "integration")

    prom = ("docker", "compose", "exec", "-T", "-w", "/etc/prometheus", "prometheus", "promtool")
    run(*prom, "check", "config", "/etc/prometheus/prometheus.yml")
    run(*prom, "test", "rules", "alerts.test.yml")
    create_topics()
    python("pgmigrate", "-d", "db", "-t", "latest", "migrate")
    python("scripts.seed")
    python("jobs.moderation_monitor")
    print("OK. Run python -m scripts.demo or start the processes separately.")


if __name__ == "__main__":
    main()
