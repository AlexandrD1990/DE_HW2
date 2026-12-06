# HW2: ETL из Frankfurter API в PostgreSQL на Airflow

## Связь с ДЗ1

Это продолжение ДЗ1 (https://github.com/AlexandrD1990/DE_HW1), где я забирал курсы валют из Frankfurter API и складывал их в Postgres одним ноутбуком. В ДЗ2 тот же пайплайн переехал в Airflow: теперь это не один скрипт, а восемь шагов, между слоями хранения и с инкрементальной докачкой.

Репозиторий ДЗ2: https://github.com/AlexandrD1990/DE_HW2

## Источник и гранулярность

- **Источник:** https://api.frankfurter.dev/v2/rates

Одна строка один курс на конкретную дату для конкретной пары валют. Ключ - `(rate_date, base_currency, quote_currency)`. Пример:

```json
{"date": "2026-10-01", "base": "USD", "quote": "EUR", "rate": 0.88301}
```

Чтобы пайплайн можно было воспроизвести, ответ API за весь интервал сохранён в `sample_data/frankfurter_sample.json`. Если запускать с `source=api`, DAG сходит в API сам.

## Архитектура слоёв

```
Frankfurter API
   |  extract_to_stg
   v
stg.exchange_rates_raw    - сырые данные, всё копится
   |  transform_stg_to_ods
   v
ods.exchange_rates        - очищенные данные, одна строка на курс
   |  transform_ods_to_history
   v
ods.exchange_rates_history - история изменений
```

Плюс две вспомогательные таблицы: `meta.etl_watermark` (до какой даты уже загружено) и `ref.currencies` (справочник валют для проверок).

**STG: `stg.exchange_rates_raw`.** Сюда падает всё, что пришло из API, как есть. Каждый запуск добавляет новую партию с меткой `batch_id`, старые не трогаем. Уникальность по `(rate_date, base_currency, quote_currency, batch_id)`.

**ODS: `ods.exchange_rates`.** Здесь одна строка на курс. Если такой курс уже был, значение обновляется (`ON CONFLICT DO UPDATE`), дублей не появляется. Ключ `(rate_date, base_currency, quote_currency)`.

**История: `ods.exchange_rates_history`.** Та же гранулярность, плюс `valid_from`, `valid_to`, `is_current`. Когда курс меняется, старая версия закрывается, новая открывается. Ограничение в базе: не больше одной актуальной версии на ключ.

**Watermark: `meta.etl_watermark`.** Одна строка на пайплайн, поле `last_rate_date` до какой даты уже загружено. Обновляется только после успешных проверок ODS.

**Справочник: `ref.currencies`.** Восемь валют, используется в проверке «валюта из списка».

## DAG: `frankfurter_etl`

8 задач, TaskFlow API + BashOperator, идут по цепочке:

```
check_source_watermark -> extract_to_stg -> validate_stg
  -> transform_stg_to_ods -> transform_ods_to_history
  -> validate_ods -> update_watermark -> dbt_run
```

- `check_source_watermark` - читает watermark, отдаёт параметры запуска дальше.
- `extract_to_stg` - забирает данные (из файла или API) и пишет в STG с новым `batch_id`.
- `validate_stg` - три проверки на текущей партии: нет пустых полей, курс > 0, валюта есть в справочнике.
- `transform_stg_to_ods` - перекладывает партию в ODS через upsert.
- `transform_ods_to_history` - обновляет историю: закрывает изменившиеся версии, добавляет новые.
- `validate_ods` - две проверки на всём ODS: нет дублей по ключу, нет отрицательных курсов.
- `update_watermark` - сдвигает watermark на `date_to`. Только после успешных проверок.
- `dbt_run` - запускает `dbt run` и `dbt test` в папке `dbt/`.

## Запуск

### Требования

- Docker Desktop (Compose v2)
- Свободные порты `5432` (Postgres), `8080` (Airflow UI)

### Шаги

```bash
cd DE_HW2
cp .env.example .env
# обязательно заменить AIRFLOW_FERNET_KEY (см. ниже: Секреты и `.env`)

docker compose up -d
docker compose ps
```

Должно получиться так: `de_postgres` healthy, `airflow_init` exited (0), веб-сервер `airflow-webserver` и планировщик `airflow-scheduler` running.

Если новые DAG на паузе, снять с паузы:

```bash
docker exec airflow_scheduler airflow dags unpause frankfurter_etl
```

Открыть UI: http://localhost:8080, логин `admin`, пароль из `.env`.

### Секреты и `.env`: `AIRFLOW_FERNET_KEY`

`.env` содержит секреты и **не коммитится** (в `.gitignore`). В репозитории только `.env.example` с placeholder'ами.

Из всех переменных **обязательно** заменить только `AIRFLOW_FERNET_KEY` Airflow валидирует его при старте (должен быть 44 символа base64-urlsafe).
Сгенерировать `AIRFLOW_FERNET_KEY` (из корня `DE_HW2`):

```bash
cd DE_HW2
cp .env.example .env

NEW_FERNET=$(docker run --rm apache/airflow:2.9.3-python3.10 python -c \
  "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())")
sed -i "s|^AIRFLOW_FERNET_KEY=.*|AIRFLOW_FERNET_KEY=${NEW_FERNET}|" .env
```

### Запуск пакетов

Пакет 1 (`2026-10-01..2026-10-15`):

```bash
docker exec airflow_scheduler airflow dags trigger frankfurter_etl \
  --conf '{"date_from": "2026-10-01", "date_to": "2026-10-15", "source": "fixed"}'
```

Пакет 2 (`2026-10-16..2026-11-15`):

```bash
docker exec airflow_scheduler airflow dags trigger frankfurter_etl \
  --conf '{"date_from": "2026-10-16", "date_to": "2026-11-15", "source": "fixed"}'
```

Повтор пакета 2 тот же `--conf`.

## Как работает докачка

Watermark - это дата, до которой уже загружено. При первом запуске он пустой, грузим всё. При следующих только то, что больше watermark.

- Пакет 1: watermark пустой, грузим `2026-10-01..15`, ставим watermark на `2026-10-15`. В ODS 105 строк.
- Пакет 2: watermark `2026-10-15`, грузим только `2026-10-16..11-15`, ставим watermark на `2026-11-15`. В ODS 322 строки.
- Повтор пакета 2: watermark уже `2026-11-15`, новых строк нет, ODS не меняется.

Если придёт запись за старую дату, она попадёт в STG (там всё копится), а в ODS обновится через upsert без дубля. Удалений нет: курсы валют не удаляются, источник только дописывает.

Цифры для проверки:

| Шаг | STG | ODS | Watermark | Дублей |
|---|---|---|---|---|
| Пакет 1 | 105 | 105 | 2026-10-15 | 0 |
| Пакет 2 | +217 | 322 | 2026-11-15 | 0 |
| Повтор пакета 2 | +217 | 322 (не изменилось) | 2026-11-15 | 0 |

Логи: `evidence/run_1_package_1.txt`, `evidence/run_2_package_2.txt`, `evidence/run_2_repeat.txt`.

## Повторный запуск

Запускал пакет 2 дважды с одинаковыми параметрами. Первый раз в ODS стало 322 строки, второй раз те же 322, watermark тот же, дублей 0. Логи в `evidence/run_2_package_2.txt` и `evidence/run_2_repeat.txt`.

## Проверки качества

В STG проверяю, что нет пустых полей, курс больше нуля и валюта есть в справочнике. В ODS что нет дублей по ключу и нет отрицательных курсов. Если проверка не проходит, задача падает с `ValueError`, пайплайн останавливается.

Показал два сценария:

- **Success:** все проверки зелёные, `bad rows = 0`, `unique = 0`. Лог `evidence/quality_success.log`.
- **Failure:** вставил в ODS строку `('2026-11-16', 'USD', 'XXX', -1)`. Запустил DAG `validate_ods` упал, `update_watermark` не запустился (`upstream_failed`), весь запуск failed. Traceback в `evidence/quality_failure.log`. Потом плохую строку удалил.

## История изменений (SCD2)

В `ods.exchange_rates_history` хранятся версии курса. Когда значение меняется, старая версия закрывается (`valid_to = сейчас`, `is_current = false`), новая открывается (`is_current = true`). Ограничение в базе: не больше одной актуальной версии на ключ.

Проверял так: изменил курс `2026-10-01 USD/EUR` с `0.883010` на `0.99999`, запустил DAG. В истории стало две строки старая закрыта, новая актуальна. Запустил ещё раз без изменений по-прежнему две строки, третьей нет. Дополнительно проверил: `one_current_per_key = 0` (нет ключей с двумя актуальными), `overlap = 0` (интервалы не пересекаются). Лог `evidence/scd2_demo.log`.

Границы истории задаёт время загрузки (`NOW()`), бизнес-время `rate_date`. Удалений нет, источник только дописывает.

## dbt

В папке `dbt/` две модели:

- `stg_exchange_rates` - view, читает `stg.exchange_rates_raw` через `source`;
- `ods_exchange_rates` - incremental, читает `stg_exchange_rates` через `ref`.

Тесты: `not_null` на полях и `accepted_values` на валютах. В DAG есть задача `dbt_run`, которая запускает `dbt run` и `dbt test`. `dbt-postgres` ставится через `_PIP_ADDITIONAL_REQUIREMENTS` в `docker-compose.yml`, папка `dbt/` монтируется в контейнер.

Результат: `dbt run` две модели созданы, `dbt test` 10 тестов, все PASS. Лог `evidence/dbt_run.log`.

Одна деталь: `dbt.ods_exchange_rates` получается больше, чем `ods.exchange_rates` (1484 против 322), потому что STG append-only и incremental с `WHERE rate_date > MAX(...)` накапливает строки из разных партий.

## Команды чтения слоёв

```bash
# STG по batch
docker exec -i de_postgres psql -U de_user -d raw_data -c \
  "SELECT batch_id, MIN(rate_date), MAX(rate_date), COUNT(*) FROM stg.exchange_rates_raw GROUP BY batch_id ORDER BY MIN(rate_date);"

# ODS
docker exec -i de_postgres psql -U de_user -d raw_data -c \
  "SELECT MIN(rate_date), MAX(rate_date), COUNT(*) FROM ods.exchange_rates;"

# SCD2 history
docker exec -i de_postgres psql -U de_user -d raw_data -c \
  "SELECT rate_date, rate, valid_from, valid_to, is_current FROM ods.exchange_rates_history WHERE rate_date = '2026-10-01' AND quote_currency = 'EUR' ORDER BY valid_from;"

# watermark
docker exec -i de_postgres psql -U de_user -d raw_data -c \
  "SELECT * FROM meta.etl_watermark;"

# unique-check
docker exec -i de_postgres psql -U de_user -d raw_data -c \
  "SELECT COUNT(*) FROM (SELECT rate_date, base_currency, quote_currency FROM ods.exchange_rates GROUP BY 1,2,3 HAVING COUNT(*) > 1) t;"

# dbt
MSYS_NO_PATHCONV=1 docker exec airflow_scheduler bash -c \
  "cd /opt/airflow/dbt && /home/airflow/.local/bin/dbt run --profiles-dir . && /home/airflow/.local/bin/dbt test --profiles-dir ."
```

## Evidence

В папке `evidence/` лежат подтверждения:

| Файл | Что доказывает |
|---|---|
| `run_1_package_1.txt` | Пакет 1: 105 строк, watermark `2026-10-15` |
| `run_2_package_2.txt` | Пакет 2: 322 строки, watermark `2026-11-15` |
| `run_2_repeat.txt` | Повтор пакета 2: 322 строки (не изменилось), дублей 0 |
| `quality_failure.log` | `validate_ods` failed, `update_watermark` upstream_failed |
| `quality_success.log` | Все задачи success, `bad rows = 0`, `unique = 0` |
| `scd2_demo.log` | 2 версии, повтор без третьей, `one_current_per_key = 0`, `overlap = 0` |
| `dbt_run.log` | `dbt run` Completed successfully, `dbt test` PASS=10 |

## Структура репозитория

```text
DE_HW2/
  README.md
  .env.example
  .gitignore
  docker-compose.yml
  requirements.txt
  dags/
    frankfurter_etl_dag.py
  sql/
    init/
      00_create_airflow_db.sh
      01_schemas.sql
      02_stg.sql
      03_ods.sql
      04_meta_watermark.sql
      05_ref_currencies.sql
      06_ods_history.sql
    transform/
      stg_to_ods.sql
  sample_data/
    frankfurter_sample.json
  dbt/
    dbt_project.yml
    profiles.yml
    models/
      staging/
        sources.yml
        stg_exchange_rates.sql
      ods/
        ods_exchange_rates.sql
        schema.yml
  evidence/
    run_1_package_1.txt
    run_2_package_2.txt
    run_2_repeat.txt
    quality_failure.log
    quality_success.log
    scd2_demo.log
    dbt_run.log
```

## Улучшения

- `profiles.yml` берёт логин и пароль из env, `BashOperator` их наследует из контейнера. В проде Vault или Secrets Manager.
- `sample_data/frankfurter_sample.json` фиксированный вход для воспроизводимости. С `source=api` DAG ходит в реальный API.
- SCD2 сделан SQL-функцией, не через dbt snapshot. dbt-модели идут отдельно.
- `dbt.ods_exchange_rates` накапливает дубли (1484 против 322 в `ods.exchange_rates`), потому что STG append-only, а incremental берёт `rate_date > MAX`. Для домашней тесты проходят; для прода `delete+insert`/`MERGE` или `SELECT DISTINCT ON (...) ORDER BY loaded_at DESC`.
- `stg.exchange_rates_raw` растёт с каждым запуском. Для домашки нормально, в проде TTL или партиционирование.
