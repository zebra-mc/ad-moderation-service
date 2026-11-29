from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient

from main import app
from routers.moderation import get_moderation_service


@pytest.fixture
def client():
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client


@pytest.fixture
def valid_ad():
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 100,
        "name": "Велосипед",
        "description": "Горный велосипед в хорошем состоянии",
        "category": 3,
        "images_qty": 2,
    }


@pytest.fixture
def mock_moderation_service():
    service = Mock()
    service.simple_predict = AsyncMock()
    app.dependency_overrides[get_moderation_service] = lambda: service
    try:
        yield service
    finally:
        app.dependency_overrides.pop(get_moderation_service, None)
