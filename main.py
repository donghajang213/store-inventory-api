import os
import secrets
import json
import logging
from functools import lru_cache
from uuid import uuid4

from confluent_kafka import KafkaException, Producer
from hashlib import sha256
from typing import Annotated

import psycopg
from psycopg.types.json import Jsonb
from fastapi import Depends, FastAPI, HTTPException, Path, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_fastapi_instrumentator import Instrumentator
from pwdlib import PasswordHash
from pydantic import BaseModel, Field, SecretStr

app = FastAPI()

instrumentator = Instrumentator(excluded_handlers=[r"^/metrics$"])
instrumentator.instrument(app)
instrumentator.expose(app, endpoint="/metrics", include_in_schema=False)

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


password_hasher = PasswordHash.recommended()
dummy_password_hash = password_hasher.hash(secrets.token_urlsafe(32))
SESSION_TTL_SECONDS = 30 * 60


class StaffLogin(BaseModel):
    username: str = Field(min_length=1, max_length=128)
    password: str = Field(min_length=1, max_length=1024)


@app.post("/staff/login")
def staff_login(credentials: StaffLogin, response: Response):
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        staff = conn.execute(
            "SELECT staff_id, password_hash FROM staff_users WHERE username = %s",
            (credentials.username,),
        ).fetchone()

        stored_hash = staff[1] if staff is not None else dummy_password_hash
        password_ok = password_hasher.verify(credentials.password, stored_hash)

        if staff is None or not password_ok:
            raise HTTPException(
                status_code=401,
                detail="Invalid username or password",
            )

        token = secrets.token_urlsafe(32)
        conn.execute(
            """
            INSERT INTO staff_sessions (token_hash, staff_id, expires_at)
            VALUES (%s, %s, now() + %s * interval '1 second')
            """,
            (sha256(token.encode()).digest(), staff[0], SESSION_TTL_SECONDS),
        )

    response.headers["Cache-Control"] = "no-store"
    return {
        "access_token": token,
        "token_type": "bearer",
        "expires_in": SESSION_TTL_SECONDS,
    }


staff_bearer = HTTPBearer(auto_error=False)


class InventoryUpdate(BaseModel):
    quantity: int = Field(strict=True, ge=0, le=2_147_483_647)
    reauth_password: SecretStr | None = None

logger = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def get_inventory_producer(bootstrap_servers: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap_servers,
        "message.timeout.ms": 2000,
    })


def publish_inventory_update(store_id, sku, previous_quantity, quantity):
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap_servers:
        return

    event = {
        "event_id": str(uuid4()),
        "event_type": "inventory.updated",
        "store_id": store_id,
        "sku": sku,
        "previous_quantity": previous_quantity,
        "quantity": quantity,
    }
    delivered = False

    def on_delivery(error, _message):
        nonlocal delivered
        delivered = error is None

    try:
        producer = get_inventory_producer(bootstrap_servers)
        producer.produce(
            "inventory.updated",
            key=f"{store_id}:{sku}",
            value=json.dumps(event).encode("utf-8"),
            on_delivery=on_delivery,
        )
        producer.flush(3)
        if not delivered:
            logger.error("Kafka delivery unconfirmed for event %s", event["event_id"])
    except (KafkaException, BufferError):
        logger.exception("Kafka publish failed for event %s", event["event_id"])


@app.patch("/staff/stores/{store_id}/inventory/{sku}")
def update_inventory(
    store_id: Annotated[str, Path(pattern=r"^STORE[0-9]{3}$")],
    sku: Annotated[str, Path(pattern=r"^SKU[0-9]{3}$")],
    update: InventoryUpdate,
    credentials: Annotated[
        HTTPAuthorizationCredentials | None, Depends(staff_bearer)
    ],
):
    unauthorized = HTTPException(
        status_code=401,
        detail="Valid staff session required",
        headers={"WWW-Authenticate": "Bearer"},
    )
    if credentials is None:
        raise unauthorized

    token_hash = sha256(credentials.credentials.encode()).digest()

    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        session = conn.execute(
            """
            SELECT staff_id
            FROM staff_sessions
            WHERE token_hash = %s AND expires_at > now()
            """,
            (token_hash,),
        ).fetchone()
        if session is None:
            raise unauthorized

        access = conn.execute(
            """
            SELECT 1
            FROM staff_store_access
            WHERE staff_id = %s AND store_id = %s
            """,
            (session[0], store_id),
        ).fetchone()
        if access is None:
            raise HTTPException(status_code=403, detail="Store access denied")

        current = conn.execute(
            """
            SELECT quantity
            FROM inventory
            WHERE store_id = %s AND sku = %s
            FOR UPDATE
            """,
            (store_id, sku),
        ).fetchone()
        if current is None:
            raise HTTPException(status_code=404, detail="Inventory not found")

        if abs(update.quantity - current[0]) >= 10:
            supplied = update.reauth_password
            password = supplied.get_secret_value() if supplied else ""

            staff = conn.execute(
                "SELECT password_hash FROM staff_users WHERE staff_id = %s",
                (session[0],),
            ).fetchone()

            if (
                not 1 <= len(password) <= 1024
                or staff is None
                or not password_hasher.verify(password, staff[0])
            ):
                raise HTTPException(
                    status_code=403,
                    detail="Password confirmation required for large inventory changes",
                )

        row = conn.execute(
            """
            UPDATE inventory
            SET quantity = %s
            WHERE store_id = %s AND sku = %s
            RETURNING quantity
            """,
            (update.quantity, store_id, sku),
        ).fetchone()

        if current[0] != row[0]:
            event_id = uuid4()
            event = {
                "event_id": str(event_id),
                "event_type": "inventory.updated",
                "store_id": store_id,
                "sku": sku,
                "previous_quantity": current[0],
                "quantity": row[0],
            }
            conn.execute(
                """
                INSERT INTO inventory_outbox (event_id, payload)
                VALUES (%s, %s)
                """,
                (event_id, Jsonb(event)),
            )

    return {"store_id": store_id, "sku": sku, "quantity": row[0]}