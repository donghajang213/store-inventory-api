from fastapi.testclient import TestClient

from main import app

client = TestClient(app)

def test_in_stock_item_returns_quantity():
    response = client.get("/stores/STORE001/inventory/SKU001")

    assert response.status_code == 200
    assert response.json() == {
        "store_id": "STORE001",
        "sku": "SKU001",
        "quantity": 12,
    }

def test_out_of_stock_item_returns_zero():
    response = client.get("/stores/STORE001/inventory/SKU002")

    assert response.status_code == 200
    assert response.json()["quantity"] == 0


def test_missing_inventory_returns_404():
    response = client.get("/stores/STORE001/inventory/SKU999")

    assert response.status_code == 404
    assert response.json()["detail"] == "Inventory not found"


def test_invalid_sku_returns_422():
    response = client.get("/stores/STORE001/inventory/abc")

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["path", "sku"]