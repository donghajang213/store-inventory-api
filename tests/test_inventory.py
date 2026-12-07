import os
from uuid import uuid4

import psycopg

from fastapi.testclient import TestClient

from main import app, password_hasher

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

def test_staff_update_without_token_returns_401():
    response = client.patch(
        "/staff/stores/STORE001/inventory/SKU001",
        json={"quantity": 13},
    )

    assert response.status_code == 401


def test_staff_can_update_only_assigned_store():
    database_url = os.environ["DATABASE_URL"]
    username = f"test_staff_{uuid4().hex}"
    password = uuid4().hex
    inventory_path = "/stores/STORE001/inventory/SKU001"

    with psycopg.connect(database_url) as conn:
        staff_id = conn.execute(
            """
            INSERT INTO staff_users (username, password_hash)
            VALUES (%s, %s)
            RETURNING staff_id
            """,
            (username, password_hasher.hash(password)),
        ).fetchone()[0]

        conn.execute(
            """
            INSERT INTO staff_store_access (staff_id, store_id)
            VALUES (%s, %s)
            """,
            (staff_id, "STORE001"),
        )

    original_quantity = None
    try:
        login = client.post(
            "/staff/login",
            json={"username": username, "password": password},
        )
        assert login.status_code == 200
        headers = {"Authorization": f"Bearer {login.json()['access_token']}"}

        current = client.get(inventory_path)
        assert current.status_code == 200
        original_quantity = current.json()["quantity"]
        new_quantity = 13 if original_quantity != 13 else 12

        denied = client.patch(
            "/staff/stores/STORE002/inventory/SKU001",
            headers=headers,
            json={"quantity": new_quantity},
        )
        assert denied.status_code == 403

        allowed = client.patch(
            f"/staff{inventory_path}",
            headers=headers,
            json={"quantity": new_quantity},
        )
        assert allowed.status_code == 200

        updated = client.get(inventory_path)
        assert updated.status_code == 200
        assert updated.json()["quantity"] == new_quantity

        large_quantity = new_quantity + 10

        missing_password = client.patch(
            f"/staff{inventory_path}",
            headers=headers,
            json={"quantity": large_quantity},
        )
        assert missing_password.status_code == 403

        wrong_password = client.patch(
            f"/staff{inventory_path}",
            headers=headers,
            json={
                "quantity": large_quantity,
                "reauth_password": f"{password}-wrong",
            },
        )
        assert wrong_password.status_code == 403
        assert client.get(inventory_path).json()["quantity"] == new_quantity

        confirmed = client.patch(
            f"/staff{inventory_path}",
            headers=headers,
            json={"quantity": large_quantity, "reauth_password": password},
        )
        assert confirmed.status_code == 200
        assert client.get(inventory_path).json()["quantity"] == large_quantity
    finally:
        with psycopg.connect(database_url) as conn:
            if original_quantity is not None:
                conn.execute(
                    """
                    UPDATE inventory SET quantity = %s
                    WHERE store_id = %s AND sku = %s
                    """,
                    (original_quantity, "STORE001", "SKU001"),
                )
            conn.execute("DELETE FROM staff_sessions WHERE staff_id = %s", (staff_id,))
            conn.execute("DELETE FROM staff_store_access WHERE staff_id = %s", (staff_id,))
            conn.execute("DELETE FROM staff_users WHERE staff_id = %s", (staff_id,))