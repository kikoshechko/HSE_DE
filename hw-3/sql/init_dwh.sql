CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS snapshots;
CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS mart;

-- сырой ответ API: одна строка = один город за один месяц (пакет)
CREATE TABLE IF NOT EXISTS stg.weather_raw (
    batch_id      VARCHAR(7)   NOT NULL,  -- месяц пакета, например 2024-03
    city          VARCHAR(50)  NOT NULL,
    period_start  DATE         NOT NULL,
    period_end    DATE         NOT NULL,
    request_url   TEXT         NOT NULL,
    payload       JSONB        NOT NULL,
    loaded_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, city)
);

-- журнал загрузок: какие пакеты и когда обработаны
CREATE TABLE IF NOT EXISTS meta.load_log (
    id          SERIAL       PRIMARY KEY,
    batch_id    VARCHAR(7)   NOT NULL,
    run_id      TEXT         NOT NULL,
    stage       VARCHAR(20)  NOT NULL,
    rows_count  INTEGER,
    logged_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);
