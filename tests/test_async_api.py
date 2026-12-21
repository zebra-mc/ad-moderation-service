import json
from datetime import datetime
from unittest.mock import AsyncMock

import pytest

from services.moderation import ItemNotFoundError, TaskNotFoundError


@pytest.fixture
def mock_tasks(mock_moderation_service):
    mock_moderation_service.async_predict = AsyncMock(return_value=7)
    mock_moderation_service.moderation_result = AsyncMock()
    return mock_moderation_service


@pytest.mark.parametrize("body", [
    {}, {"item_id": None}, {"item_id": True}, {"item_id": 0},
    {"item_id": -1}, {"item_id": 1.5}, {"item_id": 1.0},
    {"item_id": "1"}, {"item_id": "abc"}, {"item_id": 2**63},
])
def test_async_predict_invalid_item_id(client, mock_tasks, body):
    response = client.post("/async_predict", json=body)

    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["body", "item_id"]
    mock_tasks.async_predict.assert_not_awaited()


@pytest.mark.parametrize("item_id", [1, 2**63 - 1])
def test_async_predict_accepted(client, mock_tasks, item_id):
    response = client.post("/async_predict", json={"item_id": item_id})

    assert response.status_code == 202
    assert response.json() == {"task_id": 7, "status": "pending"}
    mock_tasks.async_predict.assert_awaited_once_with(item_id)
    mock_tasks.predict_with_delay.assert_not_awaited()


def test_async_predict_rejects_extra_fields(client, mock_tasks):
    response = client.post("/async_predict", json={"item_id": 1, "task_id": 5})
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["body", "task_id"]
    mock_tasks.async_predict.assert_not_awaited()


def test_async_predict_not_found(client, mock_tasks):
    mock_tasks.async_predict.side_effect = ItemNotFoundError
    response = client.post("/async_predict", json={"item_id": 1})

    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}


@pytest.mark.parametrize("task_id", ["0", "-1", "abc", "1.0", "1e2", str(2**63)])
def test_moderation_result_invalid_id(client, mock_tasks, task_id):
    response = client.get(f"/moderation_result/{task_id}")

    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["path", "task_id"]
    mock_tasks.moderation_result.assert_not_awaited()


@pytest.mark.parametrize("status, result, error", [
    ("pending", None, None), ("completed", True, None),
    ("completed", False, None), ("failed", None, "Item not found"),
])
def test_moderation_result(client, mock_tasks, status, result, error):
    body = {"task_id": 7, "status": status, "is_violation": result, "error_message": error}
    mock_tasks.moderation_result.return_value = body

    response = client.get("/moderation_result/7")

    assert response.status_code == 200
    assert response.json() == body
    mock_tasks.moderation_result.assert_awaited_once_with(7)


def test_moderation_result_not_found(client, mock_tasks):
    mock_tasks.moderation_result.side_effect = TaskNotFoundError
    response = client.get("/moderation_result/1")

    assert response.status_code == 404
    assert response.json() == {"detail": "Task not found"}


def test_async_openapi(client):
    paths = client.get("/openapi.json").json()["paths"]
    assert set(paths["/async_predict"]["post"]["responses"]) == {"202", "400", "404", "500", "503"}
    assert set(paths["/moderation_result/{task_id}"]["get"]["responses"]) == {
        "200", "400", "404", "500", "503",
    }


def test_prediction_audit(client, valid_ad, mock_moderation_service, audit_file):
    mock_moderation_service.simple_predict.return_value = True
    mock_moderation_service.predict_with_delay.return_value = False
    item_id = valid_ad["item_id"]

    assert client.get("/simple_predict", params={"item_id": item_id}).json() is True
    assert client.post("/predict", json=valid_ad).json() is False

    records = [json.loads(line) for line in audit_file.read_text(encoding="utf-8").splitlines()]
    assert len(records) == 2
    for record, endpoint, expected in zip(records, ["/simple_predict", "/predict"], [True, False]):
        assert datetime.fromisoformat(record["timestamp"]).tzinfo is not None
        assert record["item_id"] == item_id
        assert record["is_violation"] is expected
        assert record["endpoint"] == endpoint


def test_audit_error_does_not_change_response(client, valid_ad, audit_file):
    audit_file.mkdir()  # Файл с таким именем открыть на запись не получится.
    response = client.post("/predict", json=valid_ad)

    assert response.status_code == 200
    assert response.json() is False
