import os
from typing import Annotated

import psycopg
from fastapi import FastAPI, HTTPException, Path

app = FastAPI()

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/stores/{store_id}/inventory/{sku}")
def get_inventory(
    store_id: Annotated[str, Path(pattern=r"^STORE[0-9]{3}$")],
    sku: Annotated[str, Path(pattern=r"^SKU[0-9]{3}$")],
):
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        row = conn.execute(
            """
            SELECT quantity
            FROM inventory
            WHERE store_id = %s AND sku = %s
            """,
            (store_id, sku),
        ).fetchone()

    if row is None:
        raise HTTPException(status_code=404, detail="Inventory not found")
    return {"store_id": store_id, "sku": sku, "quantity": row[0]}