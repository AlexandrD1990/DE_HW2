from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timedelta

import requests
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from airflow.operators.bash import BashOperator

API_URL = "https://api.frankfurter.dev/v2/rates"
QUOTES = ["EUR", "GBP", "JPY", "CNY", "CHF", "CAD", "AUD"]
BASE = "USD"
PIPELINE = "frankfurter_rates"

default_args = {
    "owner": "de_user",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


def get_pg_hook() -> PostgresHook:
    return PostgresHook(postgres_conn_id="de_postgres")


@dag(
    dag_id="frankfurter_etl",
    schedule=None,
    start_date=datetime(2026, 10, 1),
    catchup=False,
    default_args=default_args,
    tags=["hw2", "frankfurter"],
    params={"date_from": "2026-10-01", "date_to": "2026-11-15", "source": "api"},
)
def frankfurter_etl():

    @task
    def check_source_watermark(**context) -> dict:
        hook = get_pg_hook()
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT last_rate_date FROM meta.etl_watermark WHERE pipeline = %s",
                (PIPELINE,),
            )
            row = cur.fetchone()
        watermark = row[0].isoformat() if row and row[0] else None
        params = context["params"]
        return {
            "watermark": watermark,
            "date_from": params["date_from"],
            "date_to": params["date_to"],
            "source": params["source"],
        }

    @task
    def extract_to_stg(cfg: dict, **context) -> str:
        batch_id = f"{context['run_id']}_{uuid.uuid4().hex[:8]}"
        if cfg["source"] == "fixed":
            path = "/opt/airflow/sample_data/frankfurter_sample.json"
            with open(path) as f:
                rows = json.load(f)
            rows = [
            r for r in rows
            if cfg["date_from"] <= r["date"] <= cfg["date_to"]
        ]    
        else:
            resp = requests.get(
                API_URL,
                params={
                    "base": BASE,
                    "quotes": ",".join(QUOTES),
                    "from": cfg["date_from"],
                    "to": cfg["date_to"],
                },
                timeout=30,
            )
            resp.raise_for_status()
            payload = resp.json()
            # API v2 может вернуть {"rates": [...]} или список — нормализуем
            rows = payload["rates"] if isinstance(payload, dict) and "rates" in payload else payload

        if not rows:
            raise ValueError("Источник вернул пустой ответ — нечего грузить")

        hook = get_pg_hook()
        with hook.get_conn() as conn, conn.cursor() as cur:
            from psycopg2.extras import execute_values
            execute_values(
                cur,
                """
                INSERT INTO stg.exchange_rates_raw
                    (rate_date, base_currency, quote_currency, rate, batch_id)
                VALUES %s
                ON CONFLICT (rate_date, base_currency, quote_currency, batch_id)
                DO NOTHING
                """,
                [
                    (r["date"], r["base"], r["quote"], float(r["rate"]), batch_id)
                    for r in rows
                ],
            )
            conn.commit()
        return batch_id

    @task
    def validate_stg(batch_id: str) -> None:
        hook = get_pg_hook()
        with hook.get_conn() as conn, conn.cursor() as cur:
            checks = {
                "not_null": """
                    SELECT COUNT(*) FROM stg.exchange_rates_raw
                    WHERE batch_id = %s
                      AND (rate_date IS NULL OR base_currency IS NULL
                           OR quote_currency IS NULL OR rate IS NULL)
                """,
                "rate_positive": """
                    SELECT COUNT(*) FROM stg.exchange_rates_raw
                    WHERE batch_id = %s AND rate <= 0
                """,
                "currency_ref": """
                    SELECT COUNT(*) FROM stg.exchange_rates_raw s
                    LEFT JOIN ref.currencies c ON c.code = s.quote_currency
                    WHERE s.batch_id = %s AND c.code IS NULL
                """,
            }
            for name, sql in checks.items():
                cur.execute(sql, (batch_id,))
                bad = cur.fetchone()[0]
                if bad > 0:
                    raise ValueError(f"Quality check '{name}' failed: {bad} bad rows in batch {batch_id}")

    @task
    def transform_stg_to_ods(batch_id: str, cfg: dict) -> int:
        hook = get_pg_hook()
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ods.exchange_rates
                    (rate_date, base_currency, quote_currency, rate, updated_at)
                SELECT rate_date, base_currency, quote_currency, rate, NOW()
                FROM stg.exchange_rates_raw
                WHERE batch_id = %s
                ON CONFLICT (rate_date, base_currency, quote_currency)
                DO UPDATE SET
                    rate = EXCLUDED.rate,
                    updated_at = NOW()
                WHERE ods.exchange_rates.rate IS DISTINCT FROM EXCLUDED.rate
                """,
                (batch_id,),
            )
            affected = cur.rowcount
            conn.commit()
        return affected

    @task
    def transform_ods_to_history(transform_result: int) -> int:
        hook = get_pg_hook()
        with hook.get_conn() as conn, conn.cursor() as cur:
            # 1. закрыть старые версии, у которых rate изменился
            cur.execute("""
                UPDATE ods.exchange_rates_history h
                SET valid_to = NOW(), is_current = FALSE
                FROM ods.exchange_rates o
                WHERE h.rate_date = o.rate_date
                AND h.base_currency = o.base_currency
                AND h.quote_currency = o.quote_currency
                AND h.is_current = TRUE
                AND h.rate IS DISTINCT FROM o.rate
            """)

            cur.execute("""
                INSERT INTO ods.exchange_rates_history
                    (rate_date, base_currency, quote_currency, rate, valid_from, is_current)
                SELECT o.rate_date, o.base_currency, o.quote_currency, o.rate, NOW(), TRUE
                FROM ods.exchange_rates o
                LEFT JOIN ods.exchange_rates_history h
                ON h.rate_date = o.rate_date
                AND h.base_currency = o.base_currency
                AND h.quote_currency = o.quote_currency
                AND h.is_current = TRUE
                WHERE h.id IS NULL
            """)

            inserted = cur.rowcount
            conn.commit()
        return transform_result

    @task
    def validate_ods(transform_result: int) -> int:
        hook = get_pg_hook()
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) FROM (
                    SELECT rate_date, base_currency, quote_currency
                    FROM ods.exchange_rates
                    GROUP BY 1,2,3 HAVING COUNT(*) > 1
                ) t
            """)
            if cur.fetchone()[0] > 0:
                raise ValueError("Quality check 'unique_pk' failed in ods.exchange_rates")
            cur.execute("SELECT COUNT(*) FROM ods.exchange_rates WHERE rate <= 0")
            if cur.fetchone()[0] > 0:
                raise ValueError("Quality check 'rate_positive' failed in ods.exchange_rates")
        return transform_result

    @task
    def update_watermark(cfg: dict, validate_result: int) -> None:
        hook = get_pg_hook()
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE meta.etl_watermark
                SET last_rate_date = GREATEST(COALESCE(last_rate_date, %s::date), %s::date),
                    updated_at = NOW()
                WHERE pipeline = %s
                """,
                (cfg["date_to"], cfg["date_to"], PIPELINE),
            )
            conn.commit()

    cfg = check_source_watermark()
    batch = extract_to_stg(cfg)
    validate_stg(batch)
    transform_result = transform_stg_to_ods(batch, cfg)
    history_result = transform_ods_to_history(transform_result)
    validate_result = validate_ods(history_result)
    uw = update_watermark(cfg, validate_result)

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt && dbt run --profiles-dir . && dbt test --profiles-dir .",
    )
    uw >> dbt_run


frankfurter_etl()