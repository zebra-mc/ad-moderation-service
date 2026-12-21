import pytest

from services.moderation import ItemNotFoundError


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"item_id": ""},
        {"item_id": "abc"},
        {"item_id": "true"},
        {"item_id": "null"},
        {"item_id": "1.5"},
        {"item_id": "1.0"},
        {"item_id": "1e2"},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": 2**63},
        {"item_id": "1 OR 1=1"},
    ],
)
def test_simple_predict_invalid_item_id(client, params, mock_moderation_service):
    response = client.get("/simple_predict", params=params)

    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["query", "item_id"]
    mock_moderation_service.simple_predict.assert_not_awaited()


@pytest.mark.parametrize("item_id", [1, 2**63 - 1])
@pytest.mark.parametrize("expected", [True, False])
def test_simple_predict_response(client, item_id, expected, mock_moderation_service):
    mock_moderation_service.simple_predict.return_value = expected

    response = client.get("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 200
    assert response.json() is expected
    mock_moderation_service.simple_predict.assert_awaited_once_with(item_id)


def test_simple_predict_not_found(client, mock_moderation_service):
    mock_moderation_service.simple_predict.side_effect = ItemNotFoundError

    response = client.get("/simple_predict", params={"item_id": 1})

    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}


def test_simple_predict_service_error(client, mock_moderation_service):
    mock_moderation_service.simple_predict.side_effect = RuntimeError("database is unavailable")

    response = client.get("/simple_predict", params={"item_id": 1})

    assert response.status_code == 500
    assert response.json() == {"detail": "Internal Server Error"}


def test_simple_predict_openapi(client):
    response = client.get("/openapi.json")

    assert response.status_code == 200
    operation = response.json()["paths"]["/simple_predict"]["get"]
    assert set(operation["responses"]) == {"200", "400", "404", "500", "503"}
    assert len(operation["parameters"]) == 1
    param = operation["parameters"][0]
    assert param["name"] == "item_id"
    assert param["in"] == "query"
    assert param["required"] is True
    assert param["schema"]["type"] == "integer"
    assert operation["responses"]["200"]["content"]["application/json"]["schema"]["type"] == "boolean"


@pytest.mark.parametrize(
    "params",
    [
        [("item_id", "1"), ("item_id", "2")],
        [("item_id", "abc"), ("item_id", "1")],
        [("item_id", "1"), ("item_id", "abc")],
        [("item_id", "1"), ("item_id", "1")],
    ],
)
def test_simple_predict_rejects_duplicate_item_id(client, params, mock_moderation_service):
    response = client.get("/simple_predict", params=params)

    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["query", "item_id"]
    mock_moderation_service.simple_predict.assert_not_awaited()


@pytest.mark.parametrize("method, path", [("GET", "/simple_predict"), ("POST", "/close")])
def test_unexpected_query_parameter(client, mock_moderation_service, method, path):
    response = client.request(method, path, params={"item_id": 1, "seller_id": 2})
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["query", "seller_id"]
    mock_moderation_service.simple_predict.assert_not_awaited()
    mock_moderation_service.close.assert_not_awaited()
