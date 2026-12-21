from unittest.mock import Mock, call

import pytest

from scripts import prepare
from settings import MODERATION_DLQ_TOPIC, MODERATION_TOPIC


def test_create_only_missing_topics(monkeypatch):
    initial = f"NAME PARTITIONS REPLICAS\n{MODERATION_TOPIC} 3 1\n"
    ready = initial + f"{MODERATION_DLQ_TOPIC} 1 1\n"
    run = Mock(side_effect=[initial, None, ready, ready, ready])
    monkeypatch.setattr(prepare, "run", run)
    prepare.create_topics()
    prepare.create_topics()
    commands = [c for c in run.call_args_list if "create" in c.args]
    assert commands == [call("docker", "compose", "exec", "-T", "redpanda", "rpk", "topic",
                             "create", MODERATION_DLQ_TOPIC, "-p", "1")]


def test_wrong_partition_count(monkeypatch):
    listing = f"{MODERATION_TOPIC} 1 1\n{MODERATION_DLQ_TOPIC} 1 1\n"
    monkeypatch.setattr(prepare, "run", Mock(return_value=listing))
    with pytest.raises(RuntimeError, match="at least 3"):
        prepare.create_topics()
