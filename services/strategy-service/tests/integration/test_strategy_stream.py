"""Strategy service in Compose, fed by a recorded quote stream.

History in Postgres warms an SMA cross. The live quote publishes one
signal_update into strategy_signals and audit_logs. The reconnect resends
that quote's timestamp, then one newer quote: the position stays LONG and
the signal is not duplicated.
"""

import importlib.util
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlparse, urlunparse

import pytest

INTEGRATION_ROOT = Path(__file__).resolve().parent
# integration -> tests -> strategy-service -> services -> backend
BACKEND_ROOT = INTEGRATION_ROOT.parents[3]
COMPOSE_FILE = INTEGRATION_ROOT / "docker-compose.yml"
PROJECT = "strategy-stream-itest"
DB_NAME = "strategy_stream_it"
STRATEGY_URL = "http://127.0.0.1:18009"
FAKE_URL = "http://127.0.0.1:18005"

# Tick SMA 2/3. Three 10s finish warmup FLAT. 100 enters LONG.
# The resent timestamp is rejected. The later 100 stays LONG: 3 + 1 + 1 bars.


def _tape_module():
    path = INTEGRATION_ROOT / "fake_market_data" / "server.py"
    spec = importlib.util.spec_from_file_location("recorded_quote_server", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _dotenv_database_url():
    for line in (BACKEND_ROOT / ".env").read_text().splitlines():
        if line.startswith("DATABASE_URL="):
            return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise RuntimeError("DATABASE_URL is missing from backend/.env")


def _database_urls(container_database: str):
    """Admin URL, host URL for this run, and the URL the container must use.

    Compose publishes Postgres on 127.0.0.1:5433. The URL in .env uses the
    Docker hostname `postgres`, which a process on the host cannot resolve.
    The strategy container reaches that published port through host.docker.internal.
    """
    raw = os.environ.get("DATABASE_URL", "")
    if not raw or raw.startswith("sqlite"):
        raw = _dotenv_database_url()
    parsed = urlparse(raw)
    hostname = parsed.hostname or "127.0.0.1"
    port = parsed.port or 5432
    if hostname == "postgres":
        hostname = "127.0.0.1"
        port = 5433
    auth = parsed.username or ""
    if parsed.password:
        auth = f"{auth}:{parsed.password}"
    host_netloc = f"{auth}@{hostname}:{port}" if auth else f"{hostname}:{port}"
    container_host = "host.docker.internal"
    container_netloc = (
        f"{auth}@{container_host}:{port}" if auth else f"{container_host}:{port}"
    )
    admin = urlunparse(parsed._replace(netloc=host_netloc, path="/postgres"))
    owned = urlunparse(parsed._replace(netloc=host_netloc, path=f"/{container_database}"))
    container = urlunparse(
        parsed._replace(netloc=container_netloc, path=f"/{container_database}")
    )
    return admin, owned, container


def _engines():
    from sqlalchemy import create_engine, text

    return create_engine, text


def _create_database(admin_url):
    create_engine, text = _engines()
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        with engine.connect() as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :name AND pid <> pg_backend_pid()"
                ),
                {"name": DB_NAME},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{DB_NAME}"'))
            conn.execute(text(f'CREATE DATABASE "{DB_NAME}"'))
    finally:
        engine.dispose()


def _drop_database(admin_url):
    create_engine, text = _engines()
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        with engine.connect() as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :name AND pid <> pg_backend_pid()"
                ),
                {"name": DB_NAME},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{DB_NAME}"'))
    finally:
        engine.dispose()


def _migrate(host_url):
    from alembic import command
    from alembic.config import Config

    config = Config(str(BACKEND_ROOT / "db" / "alembic.ini"))
    # ConfigParser treats % as interpolation. Escape it before handing the URL over.
    config.set_main_option("sqlalchemy.url", host_url.replace("%", "%%"))
    command.upgrade(config, "head")


def _compose_env(container_url, base_stamp):
    env = os.environ.copy()
    env.pop("COMPOSE_FILE", None)
    env.pop("COMPOSE_PROJECT_NAME", None)
    env["STRATEGY_IT_DATABASE_URL"] = container_url
    env["QUOTE_BASE_TIMESTAMP"] = base_stamp
    return env


def _compose(env, *args, check=True):
    return subprocess.run(
        [
            "docker",
            "compose",
            "-p",
            PROJECT,
            "-f",
            str(COMPOSE_FILE),
            *args,
        ],
        cwd=BACKEND_ROOT,
        env=env,
        check=check,
        capture_output=True,
        text=True,
    )


def _logs(env):
    result = _compose(env, "logs", "--tail", "200", check=False)
    return (result.stdout or "") + (result.stderr or "")


def _fail(env, message):
    pytest.fail(f"{message}\n\n{_logs(env)}")


def _open(method, url, payload=None, timeout=10):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read()
            return response.status, json.loads(body) if body else None
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            parsed = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            parsed = raw.decode(errors="replace")
        return exc.code, parsed


def _wait_for(env, description, read, ready, timeout):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = read()
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last = exc
        else:
            if ready(last):
                return last
        time.sleep(0.2)
    _fail(env, f"{description}; last={last!r}")


def _seed(host_url, history):
    from sqlalchemy.orm import Session

    from shared.trading_shared.models import MarketDataProviderQuote

    create_engine, _text = _engines()
    engine = create_engine(host_url)
    try:
        with Session(engine) as session:
            for quote in history:
                moment = datetime.fromisoformat(
                    quote["provider_timestamp"].replace("Z", "+00:00")
                )
                session.add(
                    MarketDataProviderQuote(
                        provider=quote["provider"],
                        asset_class=quote["asset_class"],
                        symbol=quote["symbol"],
                        last=Decimal(str(quote["last"])),
                        currency=quote["currency"],
                        provider_timestamp=moment,
                        received_at=moment,
                        raw_payload=quote["raw_payload"],
                    )
                )
            session.commit()
    finally:
        engine.dispose()


def _query(host_url, statement, params):
    create_engine, text = _engines()
    engine = create_engine(host_url)
    try:
        with engine.connect() as conn:
            return conn.execute(text(statement), params).mappings().all()
    finally:
        engine.dispose()


def _play(env):
    deadline = time.monotonic() + 10
    last = None
    while time.monotonic() < deadline:
        status, body = _open("POST", f"{FAKE_URL}/control/play")
        last = (status, body)
        if status == 200:
            return
        if status == 409 and isinstance(body, dict) and body.get("reason") == "nobody":
            time.sleep(0.1)
            continue
        break
    _fail(env, f"recorded stream did not start; last={last!r}")


@pytest.mark.integration
def test_warmup_stream_and_reconnect_keep_one_signal():
    base = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(seconds=30)
    base_stamp = base.strftime("%Y-%m-%dT%H:%M:%SZ")
    tape = _tape_module().load_tape(base)
    admin_url, host_url, container_url = _database_urls(DB_NAME)
    env = _compose_env(container_url, base_stamp)
    created = False
    started = False
    try:
        try:
            _create_database(admin_url)
        except Exception as exc:
            pytest.fail(
                "Postgres from Docker Compose is not reachable on the published port. "
                f"Start it with `docker compose up postgres` in backend/. ({exc})"
            )
        created = True
        _migrate(host_url)
        started = True
        up = _compose(env, "up", "-d", "--build", check=False)
        if up.returncode != 0:
            pytest.fail(
                "docker compose up failed\n"
                + (up.stdout or "")
                + (up.stderr or "")
            )
        _seed(host_url, tape["history"])
        _wait_for(
            env,
            "strategy-service did not connect to the recorded stream",
            lambda: _open("GET", f"{STRATEGY_URL}/health")[1],
            lambda body: isinstance(body, dict)
            and body.get("market_data_connection") == "CONNECTED"
            and body.get("accepted") == 0,
            timeout=180,
        )

        status, created_strategy = _open(
            "POST",
            f"{STRATEGY_URL}/strategies",
            {
                "type": "sma_cross",
                "symbol": tape["live"]["symbol"],
                "asset_class": tape["live"]["asset_class"],
                "market_data_provider": tape["live"]["provider"],
                "params": {"fast_window": 2, "slow_window": 3},
                "bar_interval_seconds": 0,
                "execution_mode": "PAPER",
            },
        )
        if status != 201:
            _fail(env, f"create strategy failed status={status} body={created_strategy!r}")
        strategy_id = created_strategy["strategy_id"]

        warmed = _wait_for(
            env,
            "strategy did not warm from quote history",
            lambda: _open("GET", f"{STRATEGY_URL}/strategies/{strategy_id}/state")[1],
            lambda body: isinstance(body, dict)
            and body.get("state") == "FLAT"
            and body.get("bars_processed") == 3
            and body.get("warmup_remaining") == 0,
            timeout=30,
        )
        assert warmed["state"] == "FLAT"
        assert warmed["bars_processed"] == 3
        assert warmed["warmup_remaining"] == 0

        _wait_for(
            env,
            "warmup audit was not written",
            lambda: _query(
                host_url,
                """
                SELECT count(*) AS n
                FROM audit_logs
                WHERE service_name = 'strategy-service'
                  AND event_type = 'WARMUP_COMPLETED'
                  AND entity_id = :strategy_id
                """,
                {"strategy_id": strategy_id},
            ),
            lambda rows: rows and rows[0]["n"] == 1,
            timeout=30,
        )
        signals_before = _query(
            host_url,
            """
            SELECT signal_id
            FROM strategy_signals
            WHERE strategy_id = :strategy_id
            """,
            {"strategy_id": strategy_id},
        )
        assert signals_before == []

        _play(env)

        live = _wait_for(
            env,
            "live quote did not leave the strategy LONG after reconnect",
            lambda: (
                _open("GET", f"{STRATEGY_URL}/strategies/{strategy_id}/state")[1],
                _open("GET", f"{STRATEGY_URL}/health")[1],
            ),
            lambda pair: isinstance(pair[0], dict)
            and isinstance(pair[1], dict)
            and pair[0].get("state") == "LONG"
            and pair[0].get("bars_processed") == 5
            and pair[1].get("market_data_connection") == "CONNECTED"
            and pair[1].get("rejected_quotes", 0) >= 1,
            timeout=30,
        )
        assert live[0]["state"] == "LONG"
        assert live[0]["bars_processed"] == 5
        assert live[1]["rejected_quotes"] >= 1
        assert live[1]["market_data_connection"] == "CONNECTED"

        expected_bar_time = datetime.fromisoformat(
            tape["live"]["provider_timestamp"].replace("Z", "+00:00")
        )
        signal_rows = _wait_for(
            env,
            "signal_update was not stored",
            lambda: _query(
                host_url,
                """
                SELECT previous_state, state, bar_time
                FROM strategy_signals
                WHERE strategy_id = :strategy_id
                ORDER BY bar_time
                """,
                {"strategy_id": strategy_id},
            ),
            lambda rows: len(rows) == 1,
            timeout=30,
        )
        assert len(signal_rows) == 1
        signal = signal_rows[0]
        assert signal["previous_state"] == "FLAT"
        assert signal["state"] == "LONG"
        assert signal["bar_time"].astimezone(timezone.utc) == expected_bar_time

        audit_rows = _query(
            host_url,
            """
            SELECT payload
            FROM audit_logs
            WHERE service_name = 'strategy-service'
              AND event_type = 'SIGNAL_STATE_CHANGED'
              AND entity_id = :strategy_id
            """,
            {"strategy_id": strategy_id},
        )
        assert len(audit_rows) == 1
        assert audit_rows[0]["payload"]["signal"]["event_type"] == "signal_update"
    finally:
        if started:
            _compose(env, "down", "-v", "--remove-orphans", check=False)
        if created:
            _drop_database(admin_url)


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-m", "integration"]))
