# Store Inventory API

매장별 상품 재고를 조회하고, 로그인한 직원이 담당 매장의 재고를 수정하는 FastAPI 프로젝트다. 재고가 품절되면 Kafka 컨슈머가 품절 기록을 PostgreSQL에 저장한다.

## 구성

- **조회·수정** · Nginx → FastAPI → PostgreSQL
- **이벤트 처리** · PostgreSQL 아웃박스 → 발행 워커 → Kafka `inventory.updated` → 품절 컨슈머 → PostgreSQL
- **빌드·배포** · GitHub Actions, Trivy, GHCR, Argo CD, 로컬 Kubernetes(kind)
- **관측·보안** · Prometheus, Grafana, Alertmanager, Falco

직원은 담당 매장만 수정할 수 있다. 한 번에 수량을 10개 이상 변경하면 비밀번호를 다시 확인한다. Kubernetes에서는 직원 인증과 권한을 검증했고, Kafka 장애 복구는 로컬 Docker Compose 환경에서 검증했다.

## 로컬 실행

준비물은 Docker Compose, Python 3.12, `uv`다. 아래 DB 초기화는 **새 로컬 DB에서 한 번만** 실행한다.

```bash
uv sync --locked
docker compose up --wait --wait-timeout 120 db kafka

(
  set -e
  for sql in init.sql migrations/*.sql; do
    docker compose exec -T db psql -U inventory -d inventory \
      -v ON_ERROR_STOP=1 < "$sql"
  done
)

docker compose --profile kafka exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic inventory.updated --partitions 1 --replication-factor 1
```

아래 환경 변수를 **API·워커·컨슈머를 띄울 로컬 터미널 각각**에서 설정한다. 예시는 Compose의 로컬 DB 접속값이다.

```bash
export DATABASE_URL='postgresql://inventory:inventory-local@127.0.0.1:5434/inventory'
export KAFKA_BOOTSTRAP_SERVERS='127.0.0.1:9092'
```

| 터미널 | 실행 명령 |
|---|---|
| API | `uv run --locked uvicorn main:app --host 127.0.0.1 --port 18083` |
| 아웃박스 워커 | `uv run --locked python outbox_worker.py` |
| 품절 컨슈머 | `uv run --locked python stockout_consumer.py` |

[FastAPI 문서](http://127.0.0.1:18083/docs)에서 공개 재고 조회를 실행할 수 있다. 직원용 수정까지 확인하려면 아래 명령으로 `STORE001`을 담당하는 로컬 실습 계정을 한 번 등록한다.

```bash
(
  set -e
  password_hash=$(uv run --locked python -c '
from getpass import getpass
from pwdlib import PasswordHash

print(PasswordHash.recommended().hash(getpass("실습용 비밀번호: ")))
')

  docker compose exec -T db psql -U inventory -d inventory \
    -v ON_ERROR_STOP=1 -v password_hash="$password_hash" <<'SQL'
WITH new_staff AS (
    INSERT INTO staff_users (username, password_hash)
    VALUES ('staff_store001', :'password_hash')
    RETURNING staff_id
)
INSERT INTO staff_store_access (staff_id, store_id)
SELECT staff_id, 'STORE001' FROM new_staff;
SQL
)
```

`/docs`에서 `POST /staff/login`으로 로그인하고, 받은 토큰을 **Authorize**에 등록한다. `PATCH /staff/stores/{store_id}/inventory/{sku}`에서 `STORE001` / `SKU001`을 `1 → 0`으로 바꾸면 컨슈머에서 `SOLD_OUT`을 확인할 수 있다.

## Kafka 장애 복구 검증

| 단계 | 확인한 결과 |
|---|---|
| Kafka 중단 중 재고 수정 | `12 → 1`, `1 → 0` 두 건이 PostgreSQL 아웃박스에 저장됐고 발행 시각은 비어 있었다. |
| Kafka 복구 후 워커 재시작 | 대기 이벤트 두 건이 발행됐고 두 행에 발행 시각이 기록됐다. |
| 같은 품절 이벤트 재전송 | 컨슈머에서 `SOLD_OUT`과 `DUPLICATE`를 확인했고, 해당 이벤트의 품절 기록은 DB에 한 건만 남았다. |

## 테스트

초기 데이터와 마이그레이션을 적용한 테스트 DB를 `DATABASE_URL`로 지정한 뒤 실행한다.

```bash
uv run --locked python -m pytest -q
```

최종 로컬 결과는 `6 passed, 1 warning`이었다.