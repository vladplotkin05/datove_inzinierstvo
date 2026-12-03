-- =====================================================================================
-- 01_dwh_schema.sql: dátový sklad (Data Warehouse), schéma `dwh`
-- Projekt: Dátové inžinierstvo, tím tuke-krakow (Kraków: letenky + Teatr Słowackiego)
-- Cieľ:    PostgreSQL 19 (overené aj na PostgreSQL 16; nepoužíva funkcie nad rámec PG 16)
--
-- Model: súhvezdie faktov (fact constellation) = niekoľko hviezdicových schém, ktoré
-- zdieľajú spoločné (conformed) dimenzie dim_date, dim_time, dim_airport, dim_airline,
-- dim_route, dim_source, dim_theater, dim_performance, dim_seat_category.
--
--   Hviezda A  fact_flight_price         cena ponuky letenky v čase      (core.flight_offer_history)
--   Hviezda B  fact_flight_sale          predaj letenky (generátor)       (core.ticket_sale)
--   Hviezda C  fact_theater_availability voľné miesta a cena v divadle    (core.theater_snapshot)
--   Hviezda D  fact_theater_sale         predaj vstupeniek (reálny/sim.)  (core.theater_sale)
--   Hviezda E  fact_market_flight_obs    letenky iných tímov              (lake.message)
--   Hviezda F  fact_market_theater_obs   divadlá iných tímov              (lake.message)
--   Hviezda G  fact_stream_event         udalosti nášho streamu           (core.event_log)
--   Hviezda H  fact_lake_message         príjem správ do data lake        (lake.message)
--
-- DWH je odvodená vrstva: skript schému zmaže a vytvorí nanovo. Všetky dáta sa dajú
-- kedykoľvek obnoviť spustením 02_etl_load.sql nad core.* a lake.*.
--
-- Spustenie:  psql -d krakow_di -f 01_dwh_schema.sql
-- =====================================================================================
\set ON_ERROR_STOP on
-- Skript je v UTF-8: na Windows psql inak predpokladá kódovanie konzoly (WIN1251/1250)
-- a slovenské texty by sa uložili/porovnávali poškodené.
\encoding UTF8

BEGIN;

DROP SCHEMA IF EXISTS dwh CASCADE;
CREATE SCHEMA dwh;
COMMENT ON SCHEMA dwh IS 'Dátový sklad (súhvezdie faktov) nad core.* a lake.*';

-- -------------------------------------------------------------------------------------
-- 1. Pomocné funkcie na čistenie dát (použité v ETL)
-- -------------------------------------------------------------------------------------

-- Bezpečný prevod textu na timestamptz. Pri chybe vráti NULL namiesto zlyhania celého ETL.
-- Opravuje jednociferné hodiny (tím 5: '2026-10-29T3:00:00Z' -> 'T03:00:00Z').
-- Čas bez časového pásma sa chápe ako miestny čas v pásme p_tz (napr. pásmo letiska).
CREATE FUNCTION dwh.try_ts(p text, p_tz text DEFAULT 'UTC')
RETURNS timestamptz LANGUAGE plpgsql STABLE AS $$
DECLARE
    s text := btrim(p);
BEGIN
    IF s IS NULL OR s = '' THEN
        RETURN NULL;
    END IF;
    s := regexp_replace(s, 'T(\d):', 'T0\1:');
    IF s ~ '\d{2}:\d{2}(:\d{2}(\.\d+)?)?\s*(Z|[+-]\d{2}(:?\d{2})?)$' THEN
        RETURN s::timestamptz;                              -- má pásmo / offset
    END IF;
    RETURN s::timestamp AT TIME ZONE coalesce(p_tz, 'UTC');  -- miestny čas
EXCEPTION WHEN others THEN
    RETURN NULL;
END $$;

-- Bezpečný prevod textu na numeric (desatinná čiarka aj bodka). Chyba -> NULL.
CREATE FUNCTION dwh.try_num(p text)
RETURNS numeric LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF p IS NULL OR btrim(p) = '' THEN
        RETURN NULL;
    END IF;
    RETURN replace(btrim(p), ',', '.')::numeric;
EXCEPTION WHEN others THEN
    RETURN NULL;
END $$;

-- Bezpečný prevod textu na integer (iba celé nezáporné/záporné čísla). Chyba -> NULL.
CREATE FUNCTION dwh.try_int(p text)
RETURNS integer LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN btrim(p) ~ '^-?\d{1,9}$' THEN btrim(p)::integer END
$$;

-- Bezpečný prevod textu na boolean ('true'/'false', 't'/'f', '1'/'0'). Inak NULL.
CREATE FUNCTION dwh.try_bool(p text)
RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE lower(btrim(p))
               WHEN 'true' THEN true  WHEN 't' THEN true  WHEN '1' THEN true
               WHEN 'false' THEN false WHEN 'f' THEN false WHEN '0' THEN false
           END
$$;

-- Kľúč dátumu YYYYMMDD v danom časovom pásme (predvolene pásmo Krakowa).
CREATE FUNCTION dwh.date_key(p_ts timestamptz, p_tz text DEFAULT 'Europe/Warsaw')
RETURNS integer LANGUAGE sql STABLE AS $$
    SELECT to_char(p_ts AT TIME ZONE coalesce(p_tz, 'Europe/Warsaw'), 'YYYYMMDD')::integer
$$;

-- Kľúč hodiny dňa (0–23) v danom časovom pásme.
CREATE FUNCTION dwh.time_key(p_ts timestamptz, p_tz text DEFAULT 'Europe/Warsaw')
RETURNS smallint LANGUAGE sql STABLE AS $$
    SELECT extract(hour FROM p_ts AT TIME ZONE coalesce(p_tz, 'Europe/Warsaw'))::smallint
$$;

-- Prepočet sumy na EUR podľa kurzu ECB z core.fx_rate (per_eur = jednotiek meny za 1 EUR).
-- Použije sa kurz z daného dňa, inak najbližší starší, inak najbližší novší.
CREATE FUNCTION dwh.to_eur(p_amount numeric, p_currency text, p_date date)
RETURNS numeric LANGUAGE sql STABLE AS $$
    SELECT CASE
        WHEN p_amount IS NULL OR p_currency IS NULL THEN NULL
        WHEN upper(p_currency) = 'EUR' THEN round(p_amount, 2)
        ELSE (SELECT round(p_amount / r.per_eur, 2)
                FROM core.fx_rate r
               WHERE r.currency = upper(p_currency)
               ORDER BY (r.rate_date <= p_date) DESC, abs(r.rate_date - p_date)
               LIMIT 1)
    END
$$;

-- Vzdušná vzdialenosť dvoch bodov v km (haversine).
CREATE FUNCTION dwh.haversine_km(lat1 numeric, lon1 numeric, lat2 numeric, lon2 numeric)
RETURNS numeric LANGUAGE sql IMMUTABLE AS $$
    SELECT round((2 * 6371 * asin(sqrt(
               power(sin(radians((lat2 - lat1)::float8) / 2), 2)
             + cos(radians(lat1::float8)) * cos(radians(lat2::float8))
             * power(sin(radians((lon2 - lon1)::float8) / 2), 2))))::numeric, 0)
$$;

-- Dátum Veľkonočnej nedele (gregoriánsky kalendár, anonymný algoritmus Meeus/Jones/Butcher).
-- Slúži na pohyblivé poľské sviatky v dim_date (Veľká noc, Turíce, Božie telo).
CREATE FUNCTION dwh.easter_sunday(y integer)
RETURNS date LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    a int := y % 19;  b int := y / 100;  c int := y % 100;
    d int := b / 4;   e int := b % 4;    f int := (b + 8) / 25;
    g int := (b - f + 1) / 3;
    h int := (19 * a + b - d - g + 15) % 30;
    i int := c / 4;   k int := c % 4;
    l int := (32 + 2 * e + 2 * i - h - k) % 7;
    m int := (a + 11 * h + 22 * l) / 451;
BEGIN
    RETURN make_date(y, (h + l - 7 * m + 114) / 31, ((h + l - 7 * m + 114) % 31) + 1);
END $$;

-- -------------------------------------------------------------------------------------
-- 2. Riadenie ETL
-- -------------------------------------------------------------------------------------

-- Vodoznak (watermark) pre inkrementálne načítanie z lake.message (posledné spracované id).
CREATE TABLE dwh.etl_watermark (
    target     text PRIMARY KEY,
    last_id    bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE dwh.etl_watermark IS 'Inkrementálne ETL: posledné spracované lake.message.id pre každý cieľ';

-- Protokol behov ETL (počty riadkov po behu).
CREATE TABLE dwh.etl_run (
    run_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    started_at  timestamptz NOT NULL,
    finished_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    row_counts  jsonb NOT NULL
);
COMMENT ON TABLE dwh.etl_run IS 'Protokol behov 02_etl_load.sql';

-- -------------------------------------------------------------------------------------
-- 3. Dimenzie
--    Každá dimenzia (okrem dátumu a času) má náhradný kľúč (surrogate key) a riadok
--    „neznámy“ s kľúčom -1, aby fakty nikdy nemali NULL v povinnom cudzom kľúči.
--    Zmeny atribútov: SCD typ 1 (prepísanie), keďže história sa uchováva vo faktoch.
-- -------------------------------------------------------------------------------------

-- Dátum (hierarchia: rok > štvrťrok > mesiac > týždeň > deň)
CREATE TABLE dwh.dim_date (
    date_key       integer PRIMARY KEY,           -- YYYYMMDD
    full_date      date NOT NULL UNIQUE,
    day_of_month   smallint NOT NULL,
    day_of_week    smallint NOT NULL,             -- ISO: 1 = pondelok ... 7 = nedeľa
    day_name_sk    text NOT NULL,
    is_weekend     boolean NOT NULL,
    is_holiday_pl  boolean NOT NULL DEFAULT false, -- poľský štátny sviatok (pevné dátumy + Veľká noc)
    iso_week       smallint NOT NULL,
    iso_year       smallint NOT NULL,
    month          smallint NOT NULL,
    month_name_sk  text NOT NULL,
    quarter        smallint NOT NULL,
    year           smallint NOT NULL,
    year_month     text NOT NULL                  -- 'YYYY-MM'
);
COMMENT ON TABLE dwh.dim_date IS 'Dimenzia dátumu; hierarchia rok > štvrťrok > mesiac > deň';

-- Hodina dňa (drill-down pod úroveň dňa)
CREATE TABLE dwh.dim_time (
    time_key    smallint PRIMARY KEY CHECK (time_key BETWEEN 0 AND 23),
    hour_label  text NOT NULL,                    -- '08:00–08:59'
    day_part_sk text NOT NULL                     -- noc / ráno / dopoludnie / popoludnie / večer
);
COMMENT ON TABLE dwh.dim_time IS 'Dimenzia času s granularitou hodiny';

-- Letisko
CREATE TABLE dwh.dim_airport (
    airport_key  integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    iata         char(3) NOT NULL UNIQUE,
    airport_name text,
    city         text,
    country      text,
    timezone     text,                            -- IANA, napr. 'Europe/Madrid'
    latitude     numeric(8,5),
    longitude    numeric(8,5),
    is_krakow    boolean NOT NULL DEFAULT false
);
COMMENT ON TABLE dwh.dim_airport IS 'Dimenzia letiska (IATA); súradnice slúžia na výpočet vzdialenosti trasy';

-- Letecká spoločnosť
CREATE TABLE dwh.dim_airline (
    airline_key  integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    airline_code text NOT NULL UNIQUE,            -- IATA kód (2–3 znaky)
    airline_name text NOT NULL,
    is_low_cost  boolean
);
COMMENT ON TABLE dwh.dim_airline IS 'Dimenzia leteckej spoločnosti';

-- Trasa (odkiaľ -> kam); hierarchia krajina > mesto > letisko cez dim_airport
CREATE TABLE dwh.dim_route (
    route_key               integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    origin_airport_key      integer NOT NULL REFERENCES dwh.dim_airport (airport_key),
    destination_airport_key integer NOT NULL REFERENCES dwh.dim_airport (airport_key),
    route_code              text NOT NULL UNIQUE,  -- 'BCN-KRK'
    distance_km             numeric(6,0),
    distance_band           text,                  -- 'do 1000 km' / '1000–1500 km' / 'nad 1500 km'
    is_to_krakow            boolean NOT NULL DEFAULT false,
    UNIQUE (origin_airport_key, destination_airport_key)
);
COMMENT ON TABLE dwh.dim_route IS 'Dimenzia trasy letu';

-- Zdroj dát (náš zberač, generátor alebo iný tím); hierarchia tím > kanál > poskytovateľ
CREATE TABLE dwh.dim_source (
    source_key   integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    source_code  text NOT NULL UNIQUE,            -- 'team_5/s3/esky', 'tuke-krakow/core/ryanair'
    team         text NOT NULL,
    channel      text,                            -- core, generator, kafka, sse, rest, s3, webhook
    provider     text,                            -- travelpayouts, ryanair, esky, flightwatch_observations ...
    domain       text NOT NULL,                   -- flights / theater / mixed
    sales_origin text NOT NULL DEFAULT 'none'     -- real / simulated / unknown / none
        CHECK (sales_origin IN ('real', 'simulated', 'unknown', 'none')),
    is_own       boolean NOT NULL DEFAULT false,
    description  text
);
COMMENT ON TABLE dwh.dim_source IS 'Dimenzia zdroja dát (náš systém aj iné tímy); sales_origin rozlišuje reálne a simulované predaje';

-- Ponuka letenky (naše ponuky z core.flight_offer); „produkt“ hviezd A a B
CREATE TABLE dwh.dim_flight_offer (
    offer_key          integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    offer_id           text NOT NULL UNIQUE,       -- prirodzený kľúč z core
    source_key         integer NOT NULL REFERENCES dwh.dim_source (source_key),
    route_key          integer NOT NULL REFERENCES dwh.dim_route (route_key),
    airline_key        integer NOT NULL REFERENCES dwh.dim_airline (airline_key),
    flight_number      text,
    departure_at       timestamptz NOT NULL,
    departure_date_key integer NOT NULL REFERENCES dwh.dim_date (date_key),
    departure_time_key smallint NOT NULL REFERENCES dwh.dim_time (time_key),
    arrival_at         timestamptz,
    stops              integer NOT NULL,
    seats_total        integer,
    current_status     text NOT NULL,             -- active / sold_out / expired (SCD1)
    first_seen_at      timestamptz NOT NULL,
    last_seen_at       timestamptz NOT NULL
);
COMMENT ON TABLE dwh.dim_flight_offer IS 'Dimenzia ponuky letenky (SCD typ 1)';

-- Divadlo (náš Teatr Słowackiego aj divadlá iných tímov)
CREATE TABLE dwh.dim_theater (
    theater_key  integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    theater_code text NOT NULL UNIQUE,
    theater_name text NOT NULL,
    city         text,
    country      text,
    timezone     text,
    team         text NOT NULL,
    is_own       boolean NOT NULL DEFAULT false
);
COMMENT ON TABLE dwh.dim_theater IS 'Dimenzia divadla';

-- Predstavenie (inscenácia v konkrétnom čase)
CREATE TABLE dwh.dim_performance (
    performance_key integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    performance_nk  text NOT NULL UNIQUE,         -- '<tím>:<id>' (prirodzený kľúč s prefixom tímu)
    theater_key     integer NOT NULL REFERENCES dwh.dim_theater (theater_key),
    title           text NOT NULL,
    stage           text,
    starts_at       timestamptz,
    starts_date_key integer REFERENCES dwh.dim_date (date_key),
    starts_time_key smallint REFERENCES dwh.dim_time (time_key),
    status          text,                         -- on_sale / sold_out / cancelled / past (SCD1)
    url             text
);
COMMENT ON TABLE dwh.dim_performance IS 'Dimenzia predstavenia (SCD typ 1)';

-- Cenová kategória / zóna sedadiel
CREATE TABLE dwh.dim_seat_category (
    category_key  integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    category_name text NOT NULL UNIQUE
);
COMMENT ON TABLE dwh.dim_seat_category IS 'Dimenzia cenovej kategórie (zóny) sedadiel';

-- Typ udalosti nášho streamu
CREATE TABLE dwh.dim_event_type (
    event_type_key integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    event_type     text NOT NULL UNIQUE,          -- 'flight.offer.price_changed'
    topic          text,                          -- 'krakow.flights.offers'
    domain         text NOT NULL,                 -- flight / theater
    entity         text NOT NULL,                 -- offer / ticket / performance / availability / tickets
    action         text NOT NULL                  -- found / observed / sold / ...
);
COMMENT ON TABLE dwh.dim_event_type IS 'Dimenzia typu udalosti (Kafka stream)';

-- -------------------------------------------------------------------------------------
-- 4. Fakty
--    Každý fakt má prirodzený kľúč zo zdroja (UNIQUE), vďaka ktorému je ETL idempotentné
--    (INSERT ... ON CONFLICT DO NOTHING).
-- -------------------------------------------------------------------------------------

-- A: cena ponuky letenky v čase. Zrno: jedno pozorovanie ceny jednej ponuky.
CREATE TABLE dwh.fact_flight_price (
    fact_id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    history_id         bigint NOT NULL UNIQUE,     -- core.flight_offer_history.id
    offer_key          integer NOT NULL REFERENCES dwh.dim_flight_offer (offer_key),
    route_key          integer NOT NULL REFERENCES dwh.dim_route (route_key),
    airline_key        integer NOT NULL REFERENCES dwh.dim_airline (airline_key),
    source_key         integer NOT NULL REFERENCES dwh.dim_source (source_key),
    observed_date_key  integer NOT NULL REFERENCES dwh.dim_date (date_key),
    observed_time_key  smallint NOT NULL REFERENCES dwh.dim_time (time_key),
    departure_date_key integer NOT NULL REFERENCES dwh.dim_date (date_key),
    observed_at        timestamptz NOT NULL,
    days_to_departure  integer NOT NULL,           -- predstih: koľko dní pred odletom
    price_kind         text NOT NULL CHECK (price_kind IN ('source', 'selling')),
                                                   -- source = cena zo zberu, selling = cena s prirážkou generátora
    price              numeric(12,2) NOT NULL,
    currency           char(3) NOT NULL,
    price_eur          numeric(12,2),
    seats_left         integer,
    seats_total        integer,
    load_factor        numeric(5,4),               -- obsadenosť 0–1 = 1 - seats_left / seats_total
    status             text NOT NULL
);
COMMENT ON TABLE dwh.fact_flight_price IS 'Fakt: pozorovanie ceny ponuky letenky (zrno = ponuka × čas pozorovania)';

-- B: predaj letenky (simulovaný generátorom). Zrno: jedna transakcia predaja.
CREATE TABLE dwh.fact_flight_sale (
    fact_id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sale_id               uuid NOT NULL UNIQUE,     -- core.ticket_sale.sale_id
    offer_key             integer NOT NULL REFERENCES dwh.dim_flight_offer (offer_key),
    route_key             integer NOT NULL REFERENCES dwh.dim_route (route_key),
    airline_key           integer NOT NULL REFERENCES dwh.dim_airline (airline_key),
    source_key            integer NOT NULL REFERENCES dwh.dim_source (source_key),
    sold_date_key         integer NOT NULL REFERENCES dwh.dim_date (date_key),
    sold_time_key         smallint NOT NULL REFERENCES dwh.dim_time (time_key),
    departure_date_key    integer NOT NULL REFERENCES dwh.dim_date (date_key),
    sold_at               timestamptz NOT NULL,
    days_before_departure integer NOT NULL,
    quantity              integer NOT NULL,
    unit_price            numeric(12,2) NOT NULL,
    total_price           numeric(12,2) NOT NULL,
    currency              char(3) NOT NULL,
    total_price_eur       numeric(12,2)
);
COMMENT ON TABLE dwh.fact_flight_sale IS 'Fakt: predaj leteniek (zrno = jedna transakcia generátora)';

-- C: dostupnosť miest v divadle. Zrno: predstavenie × kategória × snímka.
CREATE TABLE dwh.fact_theater_availability (
    fact_id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    snapshot_id          bigint NOT NULL UNIQUE,   -- core.theater_snapshot.id
    performance_key      integer NOT NULL REFERENCES dwh.dim_performance (performance_key),
    theater_key          integer NOT NULL REFERENCES dwh.dim_theater (theater_key),
    category_key         integer NOT NULL REFERENCES dwh.dim_seat_category (category_key),
    source_key           integer NOT NULL REFERENCES dwh.dim_source (source_key),
    observed_date_key    integer NOT NULL REFERENCES dwh.dim_date (date_key),
    observed_time_key    smallint NOT NULL REFERENCES dwh.dim_time (time_key),
    performance_date_key integer REFERENCES dwh.dim_date (date_key),
    observed_at          timestamptz NOT NULL,
    days_to_performance  integer,
    seats_available      integer NOT NULL,
    price                numeric(12,2),
    currency             char(3),
    price_eur            numeric(12,2)
);
COMMENT ON TABLE dwh.fact_theater_availability IS 'Fakt: snímka voľných miest a ceny (zrno = predstavenie × kategória × snímka)';

-- D: predaj vstupeniek. Zrno: jeden zistený (observed) alebo simulovaný (generator) predaj.
CREATE TABLE dwh.fact_theater_sale (
    fact_id                 bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sale_id                 uuid NOT NULL UNIQUE,  -- core.theater_sale.sale_id
    performance_key         integer NOT NULL REFERENCES dwh.dim_performance (performance_key),
    theater_key             integer NOT NULL REFERENCES dwh.dim_theater (theater_key),
    category_key            integer NOT NULL REFERENCES dwh.dim_seat_category (category_key),
    source_key              integer NOT NULL REFERENCES dwh.dim_source (source_key),
    detected_date_key       integer NOT NULL REFERENCES dwh.dim_date (date_key),
    detected_time_key       smallint NOT NULL REFERENCES dwh.dim_time (time_key),
    performance_date_key    integer REFERENCES dwh.dim_date (date_key),
    detected_from           timestamptz NOT NULL,
    detected_to             timestamptz NOT NULL,
    days_before_performance integer,
    quantity                integer NOT NULL,      -- záporné = vrátené miesta
    is_return               boolean NOT NULL,
    unit_price              numeric(12,2) NOT NULL,
    currency                char(3) NOT NULL,
    unit_price_eur          numeric(12,2),
    revenue_eur             numeric(14,2)          -- quantity × unit_price_eur
);
COMMENT ON TABLE dwh.fact_theater_sale IS 'Fakt: predaj vstupeniek (zrno = jeden zistený alebo simulovaný predaj)';

-- E: letenky iných tímov z data lake. Zrno: jedno unikátne pozorovanie letu u zdroja.
CREATE TABLE dwh.fact_market_flight_obs (
    fact_id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    obs_hash           text NOT NULL UNIQUE,       -- md5 záznamu: odstraňuje duplicity medzi správami
    lake_message_id    bigint NOT NULL,            -- prvá správa, v ktorej sa záznam objavil (lineage)
    source_key         integer NOT NULL REFERENCES dwh.dim_source (source_key),
    route_key          integer NOT NULL REFERENCES dwh.dim_route (route_key),
    airline_key        integer NOT NULL REFERENCES dwh.dim_airline (airline_key),
    observed_date_key  integer NOT NULL REFERENCES dwh.dim_date (date_key),
    observed_time_key  smallint NOT NULL REFERENCES dwh.dim_time (time_key),
    departure_date_key integer REFERENCES dwh.dim_date (date_key),
    observed_at        timestamptz NOT NULL,
    departure_at       timestamptz,
    days_to_departure  integer,
    flight_number      text,
    price              numeric(12,2),
    currency           char(3),
    price_eur          numeric(12,2),
    seats_available    integer,
    tickets_sold       integer,                    -- tím 5 (simulované)
    is_sold            boolean,                    -- tím 7 (simulované, random() < 0.9)
    is_direct          boolean
);
COMMENT ON TABLE dwh.fact_market_flight_obs IS 'Fakt: pozorovania leteniek iných tímov z data lake (normalizované)';

-- F: divadlá iných tímov z data lake. Zrno: jedno unikátne pozorovanie (snímka/zóna/predaj).
CREATE TABLE dwh.fact_market_theater_obs (
    fact_id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    obs_hash             text NOT NULL UNIQUE,
    lake_message_id      bigint NOT NULL,
    source_key           integer NOT NULL REFERENCES dwh.dim_source (source_key),
    theater_key          integer NOT NULL REFERENCES dwh.dim_theater (theater_key),
    performance_key      integer NOT NULL REFERENCES dwh.dim_performance (performance_key),
    category_key         integer NOT NULL REFERENCES dwh.dim_seat_category (category_key),
    observed_date_key    integer NOT NULL REFERENCES dwh.dim_date (date_key),
    observed_time_key    smallint NOT NULL REFERENCES dwh.dim_time (time_key),
    performance_date_key integer REFERENCES dwh.dim_date (date_key),
    observed_at          timestamptz NOT NULL,
    seats_available      integer,
    price                numeric(12,2),
    currency             char(3),
    price_eur            numeric(12,2),
    tickets_sold         integer,
    is_sold              boolean
);
COMMENT ON TABLE dwh.fact_market_theater_obs IS 'Fakt: pozorovania divadiel iných tímov z data lake (normalizované)';

-- G: udalosti nášho streamu. Zrno: jedna udalosť v core.event_log.
CREATE TABLE dwh.fact_stream_event (
    fact_id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id          uuid NOT NULL UNIQUE,
    event_type_key    integer NOT NULL REFERENCES dwh.dim_event_type (event_type_key),
    occurred_date_key integer NOT NULL REFERENCES dwh.dim_date (date_key),
    occurred_time_key smallint NOT NULL REFERENCES dwh.dim_time (time_key),
    seq               bigint NOT NULL,
    occurred_at       timestamptz NOT NULL,
    is_published      boolean NOT NULL,
    publish_lag_s     numeric(12,3)               -- published_at - occurred_at v sekundách
);
COMMENT ON TABLE dwh.fact_stream_event IS 'Fakt: udalosť publikovaná do Kafky (monitoring streamu)';

-- H: príjem správ do data lake. Zrno: jedna správa v lake.message.
CREATE TABLE dwh.fact_lake_message (
    fact_id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    lake_message_id   bigint NOT NULL UNIQUE,
    source_key        integer NOT NULL REFERENCES dwh.dim_source (source_key),
    received_date_key integer NOT NULL REFERENCES dwh.dim_date (date_key),
    received_time_key smallint NOT NULL REFERENCES dwh.dim_time (time_key),
    received_at       timestamptz NOT NULL,
    payload_bytes     integer NOT NULL,
    is_json           boolean NOT NULL,
    item_count        integer NOT NULL            -- počet záznamov v správe (dĺžka poľa, inak 1)
);
COMMENT ON TABLE dwh.fact_lake_message IS 'Fakt: správa prijatá do data lake (objem a kvalita príjmu)';

-- -------------------------------------------------------------------------------------
-- 5. Indexy
--    PostgreSQL neindexuje cudzie kľúče automaticky; indexujeme tie, cez ktoré sa
--    filtruje a spája (dátum, trasa, predstavenie, zdroj). Veľké fakty majú BRIN na čase.
-- -------------------------------------------------------------------------------------
CREATE INDEX dim_route_origin_idx          ON dwh.dim_route (origin_airport_key);
CREATE INDEX dim_route_dest_idx            ON dwh.dim_route (destination_airport_key);
CREATE INDEX dim_flight_offer_route_idx    ON dwh.dim_flight_offer (route_key, departure_date_key);
CREATE INDEX dim_performance_theater_idx   ON dwh.dim_performance (theater_key, starts_date_key);
CREATE INDEX dim_date_year_month_idx       ON dwh.dim_date (year, month);

CREATE INDEX fact_flight_price_offer_idx   ON dwh.fact_flight_price (offer_key, observed_at);
CREATE INDEX fact_flight_price_route_idx   ON dwh.fact_flight_price (route_key, observed_date_key);
CREATE INDEX fact_flight_price_date_idx    ON dwh.fact_flight_price (observed_date_key);
CREATE INDEX fact_flight_price_dep_idx     ON dwh.fact_flight_price (departure_date_key);
CREATE INDEX fact_flight_price_airline_idx ON dwh.fact_flight_price (airline_key);
CREATE INDEX fact_flight_price_lead_idx    ON dwh.fact_flight_price (days_to_departure);
-- Krycí čiastočný index pre analýzu cien zo zdroja (Q1): umožní Index Only Scan bez čítania
-- tabuľky (overené v 04_explain.sql: Seq Scan ~50 ms -> Index Only Scan ~22 ms na 0,5 mil. riadkov).
CREATE INDEX fact_flight_price_source_cov_idx ON dwh.fact_flight_price (route_key)
    INCLUDE (days_to_departure, price_eur)
    WHERE price_kind = 'source' AND price_eur IS NOT NULL;

CREATE INDEX fact_flight_sale_offer_idx    ON dwh.fact_flight_sale (offer_key);
CREATE INDEX fact_flight_sale_route_idx    ON dwh.fact_flight_sale (route_key, sold_date_key);
CREATE INDEX fact_flight_sale_date_idx     ON dwh.fact_flight_sale (sold_date_key);
CREATE INDEX fact_flight_sale_airline_idx  ON dwh.fact_flight_sale (airline_key);

CREATE INDEX fact_theater_av_perf_idx      ON dwh.fact_theater_availability (performance_key, observed_at);
CREATE INDEX fact_theater_av_date_idx      ON dwh.fact_theater_availability (observed_date_key);
CREATE INDEX fact_theater_av_cat_idx       ON dwh.fact_theater_availability (category_key);

CREATE INDEX fact_theater_sale_perf_idx    ON dwh.fact_theater_sale (performance_key);
CREATE INDEX fact_theater_sale_date_idx    ON dwh.fact_theater_sale (detected_date_key);
CREATE INDEX fact_theater_sale_source_idx  ON dwh.fact_theater_sale (source_key);
CREATE INDEX fact_theater_sale_cat_idx     ON dwh.fact_theater_sale (category_key);

CREATE INDEX fact_mkt_flight_source_idx    ON dwh.fact_market_flight_obs (source_key, observed_date_key);
CREATE INDEX fact_mkt_flight_route_idx     ON dwh.fact_market_flight_obs (route_key, departure_date_key);
CREATE INDEX fact_mkt_flight_airline_idx   ON dwh.fact_market_flight_obs (airline_key);
CREATE INDEX fact_mkt_flight_obs_brin      ON dwh.fact_market_flight_obs USING brin (observed_at);

CREATE INDEX fact_mkt_theater_source_idx   ON dwh.fact_market_theater_obs (source_key, observed_date_key);
CREATE INDEX fact_mkt_theater_perf_idx     ON dwh.fact_market_theater_obs (performance_key);
CREATE INDEX fact_mkt_theater_theater_idx  ON dwh.fact_market_theater_obs (theater_key);

CREATE INDEX fact_stream_event_type_idx    ON dwh.fact_stream_event (event_type_key, occurred_date_key);
CREATE INDEX fact_stream_event_date_idx    ON dwh.fact_stream_event (occurred_date_key);

CREATE INDEX fact_lake_message_source_idx  ON dwh.fact_lake_message (source_key, received_date_key);
CREATE INDEX fact_lake_message_brin        ON dwh.fact_lake_message USING brin (received_at);

COMMIT;
