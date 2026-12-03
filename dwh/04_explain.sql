-- =====================================================================================
-- 04_explain.sql: plán vykonania dopytu Q1 („Kedy kúpiť letenku do Krakowa?“)
-- Porovnanie pôvodnej a optimalizovanej podoby dopytu. Výstup slúži ako podklad pre
-- kapitolu „Analýza plánu vykonania“ (šablóna rozboru: dwh/ANALYTIKA.md, časť 3).
--
-- EXPLAIN ANALYZE dopyt naozaj vykoná (iba SELECT, dáta nemení).
-- Spustenie:  psql -d krakow_di -f 04_explain.sql > explain_vystup.txt
-- Pred meraním spustiť 02_etl_load.sql (aktualizuje štatistiky aj visibility map).
-- Každý plán spustiť 2–3-krát a do dokumentácie brať čas z „teplej“ cache (shared hit).
-- =====================================================================================
\set ON_ERROR_STOP on
-- Skript je v UTF-8: na Windows psql inak predpokladá kódovanie konzoly (WIN1251/1250)
-- a slovenské texty by sa uložili/porovnávali poškodené.
\encoding UTF8
\pset pager off

\echo '=== Prostredie merania'
SELECT version();
SELECT (SELECT count(*) FROM dwh.fact_flight_price)                              AS riadkov_faktu,
       (SELECT count(*) FROM dwh.fact_flight_price WHERE price_kind = 'source')  AS riadkov_source,
       pg_size_pretty(pg_relation_size('dwh.fact_flight_price'))                 AS velkost_tabulky,
       pg_size_pretty(pg_relation_size('dwh.fact_flight_price_source_cov_idx'))  AS velkost_kryc_indexu,
       current_setting('work_mem')                                               AS work_mem,
       current_setting('max_parallel_workers_per_gather')                        AS paralelni_workeri;

-- -------------------------------------------------------------------------------------
-- PLÁN A: pôvodná podoba. Najprv spojí fakt so všetkými dimenziami, potom zoskupuje
-- podľa textových stĺpcov (mesto, kód trasy, textové pásmo). Krycí index sa tu vypne,
-- aby bolo vidno pôvodné správanie (Seq Scan).
-- -------------------------------------------------------------------------------------
\echo '=== PLÁN A: pôvodná podoba dopytu (bez krycieho indexu)'
BEGIN;
SET LOCAL enable_indexonlyscan = off;
SET LOCAL enable_indexscan = off;
SET LOCAL enable_bitmapscan = off;
EXPLAIN (ANALYZE, BUFFERS, SETTINGS)
WITH obs AS (
    SELECT ao.city AS mesto_odletu, r.route_code AS trasa, r.distance_km,
           CASE WHEN f.days_to_departure >= 60 THEN '1) 60+ dní'
                WHEN f.days_to_departure >= 30 THEN '2) 30–59 dní'
                WHEN f.days_to_departure >= 14 THEN '3) 14–29 dní'
                WHEN f.days_to_departure >= 7  THEN '4) 7–13 dní'
                ELSE '5) 0–6 dní' END AS predstih,
           f.price_eur
      FROM dwh.fact_flight_price f
      JOIN dwh.dim_route   r  ON r.route_key = f.route_key
      JOIN dwh.dim_airport ao ON ao.airport_key = r.origin_airport_key
     WHERE f.price_kind = 'source' AND r.is_to_krakow AND f.price_eur IS NOT NULL
), agg AS (
    SELECT mesto_odletu, trasa, distance_km, predstih, count(*) AS pozorovani,
           round(avg(price_eur), 2) AS priemer_eur,
           round(percentile_cont(0.5) WITHIN GROUP (ORDER BY price_eur)::numeric, 2) AS median_eur,
           min(price_eur) AS min_eur, max(price_eur) AS max_eur
      FROM obs
     GROUP BY mesto_odletu, trasa, distance_km, predstih
)
SELECT *, round(100 * (priemer_eur / first_value(priemer_eur)
                       OVER (PARTITION BY trasa ORDER BY predstih) - 1), 1) AS zmena_pct
  FROM agg
 ORDER BY trasa, predstih;
ROLLBACK;

-- -------------------------------------------------------------------------------------
-- PLÁN B: optimalizovaná podoba (rovnaká ako Q1 v 03_analytika.sql).
--   1. agregácia faktu nad celočíselnými kľúčmi (route_key, pásmo) ešte pred spojením,
--   2. krycí čiastočný index fact_flight_price_source_cov_idx -> Index Only Scan,
--   3. dimenzie sa pripájajú až k ~17 agregovaným riadkom,
--   4. work_mem 32 MB pre túto reláciu (triedenie pre medián sa zmestí do pamäte).
-- -------------------------------------------------------------------------------------
\echo '=== PLÁN B: optimalizovaná podoba dopytu'
BEGIN;
SET LOCAL work_mem = '32MB';
EXPLAIN (ANALYZE, BUFFERS, SETTINGS)
WITH obs AS (
    SELECT f.route_key,
           CASE WHEN f.days_to_departure >= 60 THEN 1 WHEN f.days_to_departure >= 30 THEN 2
                WHEN f.days_to_departure >= 14 THEN 3 WHEN f.days_to_departure >= 7  THEN 4
                ELSE 5 END AS pasmo,
           count(*) AS pozorovani,
           round(avg(f.price_eur), 2) AS priemer_eur,
           round(percentile_cont(0.5) WITHIN GROUP (ORDER BY f.price_eur)::numeric, 2) AS median_eur,
           min(f.price_eur) AS min_eur, max(f.price_eur) AS max_eur
      FROM dwh.fact_flight_price f
     WHERE f.price_kind = 'source' AND f.price_eur IS NOT NULL
       AND f.route_key IN (SELECT route_key FROM dwh.dim_route WHERE is_to_krakow)
     GROUP BY 1, 2
)
SELECT ao.city AS mesto_odletu, r.route_code AS trasa, r.distance_km,
       (ARRAY['60+ dní','30–59 dní','14–29 dní','7–13 dní','0–6 dní'])[o.pasmo] AS predstih,
       o.pozorovani, o.priemer_eur, o.median_eur, o.min_eur, o.max_eur,
       round(100 * (o.priemer_eur / first_value(o.priemer_eur)
                     OVER (PARTITION BY r.route_code ORDER BY o.pasmo) - 1), 1) AS zmena_pct
  FROM obs o
  JOIN dwh.dim_route   r  ON r.route_key = o.route_key
  JOIN dwh.dim_airport ao ON ao.airport_key = r.origin_airport_key
 ORDER BY r.route_code, o.pasmo;
ROLLBACK;

-- Voliteľne: plán vo formáte JSON na vizualizáciu (napr. explain.dalibo.com) a screenshot.
-- EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) <dopyt z plánu B>;
