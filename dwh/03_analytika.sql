-- =====================================================================================
-- 03_analytika.sql: analytické dopyty nad dátovým skladom dwh.*
-- Projekt: Dátové inžinierstvo, tím tuke-krakow
--
-- Príbeh (storytelling), ktorý dopyty rozprávajú:
--   Q1  Kedy kúpiť letenku do Krakowa? Cena podľa predstihu pred odletom.
--   Q2  Ako generátor dvíha ceny? Prirážka podľa obsadenosti lietadla (korelácia).
--   Q3  Ako rýchlo sa vypredáva Teatr Słowackiego? Krivka voľných miest a reálne vs. simulované predaje.
--   Q4  Súvisia prílety do Krakowa s divadelnými predstaveniami? Denná korelácia.
--   Q5  Je Kraków lacná destinácia? Cena za 100 km: naše trasy vs. mestá iných tímov.
--   Q6  Zdravie dátového toku: objem udalostí, oneskorenie publikovania, príjem do data lake.
--   R1–R3  Roll-up a drill-down (GROUP BY ROLLUP, GROUPING SETS, hierarchia dátumu a geografie).
--   Q7  Kvalita dát: letiská bez súradníc, odľahlé ceny, neznáme členy dimenzií.
--
-- Spustenie celého súboru:  psql -d krakow_di -f 03_analytika.sql
-- Mesiac pre drill-down sa dá zmeniť:  psql -v drill_month=2026-11 -d krakow_di -f 03_analytika.sql
-- =====================================================================================
\set ON_ERROR_STOP on
-- Skript je v UTF-8: na Windows psql inak predpokladá kódovanie konzoly (WIN1251/1250)
-- a slovenské texty by sa uložili/porovnávali poškodené.
\encoding UTF8
\pset pager off
\pset null '—'
\if :{?drill_month}
\else
    \set drill_month '2026-11'
\endif

-- -------------------------------------------------------------------------------------
-- Q1: Kedy kúpiť letenku do Krakowa?
-- Cena zo zdroja (price_kind = 'source', bez prirážky generátora) podľa predstihu pred
-- odletom, pre každú trasu do KRK. Posledný stĺpec: o koľko % je cena vyššia/nižšia
-- oproti nákupu 60+ dní vopred (prvé pásmo trasy).
-- -------------------------------------------------------------------------------------
\echo '=== Q1: cena letenky podľa predstihu pred odletom (trasy do KRK)'
-- Optimalizovaná podoba (pozri 04_explain.sql): najprv agregácia faktu nad úzkymi celočíselnými
-- kľúčmi (trasa, pásmo predstihu), až potom pripojenie dimenzií k 17 výsledným riadkom.
WITH obs AS (
    SELECT f.route_key,
           CASE WHEN f.days_to_departure >= 60 THEN 1 WHEN f.days_to_departure >= 30 THEN 2
                WHEN f.days_to_departure >= 14 THEN 3 WHEN f.days_to_departure >= 7  THEN 4
                ELSE 5 END                                                      AS pasmo,
           count(*)                                                             AS pozorovani,
           round(avg(f.price_eur), 2)                                           AS priemer_eur,
           round(percentile_cont(0.5) WITHIN GROUP (ORDER BY f.price_eur)::numeric, 2) AS median_eur,
           min(f.price_eur)                                                     AS min_eur,
           max(f.price_eur)                                                     AS max_eur
      FROM dwh.fact_flight_price f
     WHERE f.price_kind = 'source'
       AND f.price_eur IS NOT NULL
       AND f.route_key IN (SELECT route_key FROM dwh.dim_route WHERE is_to_krakow)
     GROUP BY 1, 2
)
SELECT ao.city                                                                  AS mesto_odletu,
       r.route_code                                                             AS trasa,
       r.distance_km,
       (ARRAY['60+ dní','30–59 dní','14–29 dní','7–13 dní','0–6 dní'])[o.pasmo] AS predstih,
       o.pozorovani, o.priemer_eur, o.median_eur, o.min_eur, o.max_eur,
       round(100 * (o.priemer_eur / first_value(o.priemer_eur)
                     OVER (PARTITION BY r.route_code ORDER BY o.pasmo) - 1), 1) AS zmena_pct_vs_najskorsie
  FROM obs o
  JOIN dwh.dim_route   r  ON r.route_key = o.route_key
  JOIN dwh.dim_airport ao ON ao.airport_key = r.origin_airport_key
 ORDER BY r.route_code, o.pasmo;

-- -------------------------------------------------------------------------------------
-- Q2: Ako generátor dvíha ceny podľa obsadenosti?
-- Pre každú predajnú cenu (selling) nájdeme poslednú cenu zo zdroja (source) tej istej
-- ponuky pred týmto okamihom; prirážka = selling / source. Výsledok podľa pásma
-- obsadenosti (load factor) a Pearsonov korelačný koeficient corr(obsadenosť, prirážka).
-- -------------------------------------------------------------------------------------
\echo '=== Q2: prirážka generátora podľa obsadenosti lietadla'
WITH sell AS (
    SELECT s.load_factor, s.price / src.price AS prirazka
      FROM dwh.fact_flight_price s
     CROSS JOIN LATERAL (
            SELECT x.price
              FROM dwh.fact_flight_price x
             WHERE x.offer_key = s.offer_key
               AND x.price_kind = 'source'
               AND x.observed_at <= s.observed_at
             ORDER BY x.observed_at DESC
             LIMIT 1) src
     WHERE s.price_kind = 'selling'
       AND s.load_factor IS NOT NULL
       AND src.price > 0
)
SELECT coalesce(lpad(((least(width_bucket(load_factor, 0, 1, 10), 10) - 1) * 10)::text, 2, '0')
                || '–' || (least(width_bucket(load_factor, 0, 1, 10), 10) * 10) || ' %', 'SPOLU') AS obsadenost,
       count(*)                                            AS pozorovani,
       round(avg(prirazka), 3)                             AS priemerna_prirazka,
       round(100 * (avg(prirazka) - 1), 1)                 AS navysenie_pct,
       -- korelácia má zmysel iba za celok: v pásme s konštantnou prirážkou (1,000) je nedefinovaná
       CASE WHEN GROUPING(least(width_bucket(load_factor, 0, 1, 10), 10)) = 1
            THEN round(corr(load_factor, prirazka)::numeric, 3) END AS korelacia_r
  FROM sell
 GROUP BY ROLLUP (least(width_bucket(load_factor, 0, 1, 10), 10))
 ORDER BY least(width_bucket(load_factor, 0, 1, 10), 10) NULLS LAST;

-- -------------------------------------------------------------------------------------
-- Q3a: Ako rýchlo sa vypredáva Teatr Słowackiego?
-- Za 100 % berieme najvyšší pozorovaný počet voľných miest predstavenia a kategórie (odhad miest
-- v predaji; prvá snímka nestačí, lebo divadlo niekedy uvoľní ďalšie miesta neskôr). Podiel sa počíta
-- ako pomer súčtov (nie priemer pomerov), takže malé kategórie nevychyľujú výsledok.
-- -------------------------------------------------------------------------------------
\echo '=== Q3a: krivka vypredania (podiel zostávajúcich voľných miest podľa dní do predstavenia)'
WITH base AS (
    SELECT f.performance_key, f.days_to_performance, f.seats_available,
           max(f.seats_available) OVER (PARTITION BY f.performance_key, f.category_key) AS v_predaji
      FROM dwh.fact_theater_availability f
      JOIN dwh.dim_theater t ON t.theater_key = f.theater_key
     WHERE t.is_own AND f.days_to_performance >= 0
)
SELECT CASE WHEN days_to_performance >= 30 THEN '1) 30+ dní'
            WHEN days_to_performance >= 15 THEN '2) 15–29 dní'
            WHEN days_to_performance >= 8  THEN '3) 8–14 dní'
            WHEN days_to_performance >= 4  THEN '4) 4–7 dní'
            WHEN days_to_performance >= 1  THEN '5) 1–3 dni'
            ELSE                                '6) v deň predstavenia' END  AS dni_do_predstavenia,
       count(DISTINCT performance_key)                                      AS predstaveni,
       round(100.0 * sum(seats_available) / nullif(sum(v_predaji), 0), 1)   AS zostava_volnych_pct
  FROM base
 GROUP BY 1
 ORDER BY 1;

-- -------------------------------------------------------------------------------------
-- Q3b: Reálne (zistené zo snímok) vs. simulované (generátor) predaje vstupeniek podľa dňa
-- v týždni predstavenia. Overuje, či generátor kopíruje reálny vzor (víkend > pracovný deň).
-- -------------------------------------------------------------------------------------
\echo '=== Q3b: reálne vs. simulované predaje vstupeniek podľa dňa v týždni predstavenia'
SELECT d.day_of_week, d.day_name_sk                                                   AS den,
       sum(f.quantity) FILTER (WHERE s.sales_origin = 'real')                         AS realne_ks,
       sum(f.quantity) FILTER (WHERE s.sales_origin = 'simulated')                    AS simulovane_ks,
       round(sum(f.revenue_eur) FILTER (WHERE s.sales_origin = 'real'), 2)            AS realne_eur,
       round(sum(f.revenue_eur) FILTER (WHERE s.sales_origin = 'simulated'), 2)       AS simulovane_eur,
       sum(-f.quantity) FILTER (WHERE f.is_return)                                    AS vratene_ks,
       round(100.0 * sum(f.quantity) FILTER (WHERE s.sales_origin = 'real')
             / nullif(sum(sum(f.quantity) FILTER (WHERE s.sales_origin = 'real')) OVER (), 0), 1) AS podiel_realnych_pct
  FROM dwh.fact_theater_sale f
  JOIN dwh.dim_source s ON s.source_key = f.source_key
  JOIN dwh.dim_date   d ON d.date_key = f.performance_date_key
 GROUP BY d.day_of_week, d.day_name_sk
 ORDER BY d.day_of_week;

-- -------------------------------------------------------------------------------------
-- Q4: Súvisia prílety do Krakowa s divadlom?
-- Pre každý deň: predané letenky na lety do KRK s odletom v ten deň a reálne predané
-- vstupenky na predstavenia v ten deň. Korelácia za celé obdobie a osobitne víkend/pracovný deň.
-- Pozor: predaj leteniek je simulovaný, preto ide o ukážku metódy, nie o kauzálny záver.
-- -------------------------------------------------------------------------------------
\echo '=== Q4: denná korelácia predaja leteniek do KRK a vstupeniek do divadla'
WITH lety AS (
    SELECT f.departure_date_key AS date_key, sum(f.quantity) AS letenky
      FROM dwh.fact_flight_sale f
      JOIN dwh.dim_route r ON r.route_key = f.route_key
     WHERE r.is_to_krakow
     GROUP BY 1
), divadlo AS (
    SELECT f.performance_date_key AS date_key, sum(f.quantity) AS vstupenky
      FROM dwh.fact_theater_sale f
      JOIN dwh.dim_source s ON s.source_key = f.source_key
     WHERE s.sales_origin = 'real'
     GROUP BY 1
), den AS (
    SELECT d.full_date, d.day_name_sk, d.is_weekend, d.is_holiday_pl,
           coalesce(l.letenky, 0) AS letenky, coalesce(v.vstupenky, 0) AS vstupenky
      FROM dwh.dim_date d
      LEFT JOIN lety l    ON l.date_key = d.date_key
      LEFT JOIN divadlo v ON v.date_key = d.date_key
     WHERE d.date_key IN (SELECT date_key FROM lety UNION SELECT date_key FROM divadlo)
)
SELECT CASE WHEN GROUPING(is_weekend) = 1 THEN 'všetky dni'
            WHEN is_weekend THEN 'víkend' ELSE 'pracovný deň' END       AS typ_dna,
       count(*)                                                        AS dni,
       round(avg(letenky), 1)                                          AS letenky_priemer_den,
       round(avg(vstupenky), 1)                                        AS vstupenky_priemer_den,
       round(corr(letenky, vstupenky)::numeric, 3)                     AS korelacia_r,
       round(regr_slope(vstupenky, letenky)::numeric, 3)               AS sklon_vstupenky_na_letenku
  FROM den
 GROUP BY ROLLUP (is_weekend)
 ORDER BY GROUPING(is_weekend), is_weekend;

-- -------------------------------------------------------------------------------------
-- Q5: Je Kraków lacná destinácia?
-- Priemerná cena letenky za 100 km letu: naše trasy do KRK (cena zo zdroja) vs. trasy
-- iných tímov z data lake (Praha, Rím, Dublin). Delené na nízkonákladové a ostatné aerolinky.
-- Lety s prestupmi (is_direct = false, hlavne esky_fast tímu 5) sú vynechané, lebo naše trasy sú iba priame.
-- -------------------------------------------------------------------------------------
\echo '=== Q5: cena za 100 km podľa cieľového mesta (náš tím vs. iné tímy)'
WITH u AS (
    SELECT 'tuke-krakow'::text AS tim, f.route_key, f.airline_key, f.price_eur
      FROM dwh.fact_flight_price f
     WHERE f.price_kind = 'source'
    UNION ALL
    SELECT s.team, f.route_key, f.airline_key, f.price_eur
      FROM dwh.fact_market_flight_obs f
      JOIN dwh.dim_source s ON s.source_key = f.source_key
     WHERE f.is_direct IS DISTINCT FROM false   -- naše dáta sú iba priame lety: porovnávať priame s priamymi
)
SELECT ad.city                                                         AS cielove_mesto,
       u.tim,
       CASE WHEN a.is_low_cost THEN 'nízkonákladové' WHEN a.is_low_cost = false THEN 'klasické'
            ELSE 'neznáme' END                                         AS typ_aerolinky,
       count(DISTINCT r.route_key)                                     AS tras,
       count(*)                                                        AS pozorovani,
       round(avg(u.price_eur), 2)                                      AS priemer_eur,
       round(avg(r.distance_km))                                       AS priemer_km,
       round(100 * avg(u.price_eur / nullif(r.distance_km, 0)), 2)     AS eur_za_100_km
  FROM u
  JOIN dwh.dim_route   r  ON r.route_key = u.route_key
  JOIN dwh.dim_airport ad ON ad.airport_key = r.destination_airport_key
  JOIN dwh.dim_airline a  ON a.airline_key = u.airline_key
 WHERE u.price_eur > 0 AND r.distance_km > 0
 GROUP BY ad.city, u.tim, 3
 ORDER BY eur_za_100_km;

-- -------------------------------------------------------------------------------------
-- Q6: Zdravie dátového toku (pre kapitolu o prevádzke).
-- -------------------------------------------------------------------------------------
\echo '=== Q6a: udalosti streamu podľa typu: počet, nepublikované, oneskorenie publikovania'
SELECT et.domain, et.event_type, et.topic,
       count(*)                                                                    AS udalosti,
       count(*) FILTER (WHERE NOT f.is_published)                                  AS nepublikovane,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY f.publish_lag_s)::numeric, 3) AS lag_median_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY f.publish_lag_s)::numeric, 3) AS lag_p95_s
  FROM dwh.fact_stream_event f
  JOIN dwh.dim_event_type et ON et.event_type_key = f.event_type_key
 GROUP BY et.domain, et.event_type, et.topic
 ORDER BY et.domain, udalosti DESC;

\echo '=== Q6b: príjem do data lake podľa tímu a kanála'
SELECT s.team AS tim, s.channel AS kanal,
       count(*)                                          AS sprav,
       sum(f.item_count)                                 AS zaznamov,
       pg_size_pretty(sum(f.payload_bytes)::bigint)      AS objem,
       round(100.0 * avg(f.is_json::int), 1)             AS platny_json_pct,
       min(f.received_at)::date                          AS od,
       max(f.received_at)::date                          AS do
  FROM dwh.fact_lake_message f
  JOIN dwh.dim_source s ON s.source_key = f.source_key
 GROUP BY s.team, s.channel
 ORDER BY sprav DESC;

-- =====================================================================================
-- ROLL-UP A DRILL-DOWN
-- =====================================================================================

-- -------------------------------------------------------------------------------------
-- R1 (roll-up po hierarchii dátumu): tržby z vstupeniek rok > štvrťrok > mesiac.
-- ROLLUP(rok, štvrťrok, mesiac) vráti detail mesiacov, medzisúčty štvrťrokov a rokov
-- a celkový súčet. GROUPING() = 1 označuje riadok medzisúčtu (stĺpec je „zrolovaný“).
-- -------------------------------------------------------------------------------------
\echo '=== R1: ROLL-UP tržieb divadla po hierarchii dátumu (rok > štvrťrok > mesiac)'
SELECT CASE WHEN GROUPING(d.year) = 1 THEN 'SPOLU' ELSE d.year::text END             AS rok,
       CASE WHEN GROUPING(d.year) = 1 THEN ''
            WHEN GROUPING(d.quarter) = 1 THEN 'Σ rok' ELSE 'Q' || d.quarter END       AS stvrtrok,
       CASE WHEN GROUPING(d.quarter) = 1 THEN ''
            WHEN GROUPING(d.month) = 1 THEN 'Σ štvrťrok' ELSE max(d.month_name_sk) END AS mesiac,
       GROUPING(d.year, d.quarter, d.month)                                          AS uroven_agregacie,
       sum(f.quantity) FILTER (WHERE s.sales_origin = 'real')                        AS realne_ks,
       sum(f.quantity) FILTER (WHERE s.sales_origin = 'simulated')                   AS simulovane_ks,
       round(sum(f.revenue_eur), 2)                                                  AS trzby_eur
  FROM dwh.fact_theater_sale f
  JOIN dwh.dim_date   d ON d.date_key = f.detected_date_key
  JOIN dwh.dim_source s ON s.source_key = f.source_key
 GROUP BY ROLLUP (d.year, d.quarter, d.month)
 ORDER BY d.year NULLS LAST, d.quarter NULLS LAST, d.month NULLS LAST;

-- -------------------------------------------------------------------------------------
-- R1-drill (drill-down): zvolený mesiac rozpadneme na ISO týždne a dni (ROLLUP týždeň > deň)
-- a potom jeden deň na časti dňa (dim_time). Mesiac: premenná drill_month (predvolene 2026-11).
-- -------------------------------------------------------------------------------------
\echo '=== R1-drill a: DRILL-DOWN mesiac -> týždeň -> deň'
SELECT CASE WHEN GROUPING(d.iso_week) = 1 THEN 'Σ mesiac ' || :'drill_month'
            ELSE 'týždeň ' || d.iso_week END                                   AS tyzden,
       CASE WHEN GROUPING(d.full_date) = 1 THEN CASE WHEN GROUPING(d.iso_week) = 0 THEN 'Σ týždeň' ELSE '' END
            ELSE to_char(d.full_date, 'DD.MM.') || ' ' || max(d.day_name_sk) END AS den,
       CASE WHEN GROUPING(d.full_date) = 0 THEN bool_or(d.is_weekend OR d.is_holiday_pl) END AS volno_alebo_sviatok,
       sum(f.quantity)                                                         AS predane_ks,
       round(sum(f.revenue_eur), 2)                                            AS trzby_eur
  FROM dwh.fact_theater_sale f
  JOIN dwh.dim_date d ON d.date_key = f.detected_date_key
 WHERE d.year_month = :'drill_month'
 GROUP BY ROLLUP (d.iso_week, d.full_date)
 ORDER BY d.iso_week NULLS LAST, d.full_date NULLS LAST;

\echo '=== R1-drill b: DRILL-DOWN deň s najvyššími tržbami v mesiaci -> časť dňa -> hodina'
WITH top_den AS (
    SELECT f.detected_date_key
      FROM dwh.fact_theater_sale f
      JOIN dwh.dim_date d ON d.date_key = f.detected_date_key
     WHERE d.year_month = :'drill_month'
     GROUP BY f.detected_date_key
     ORDER BY sum(f.revenue_eur) DESC NULLS LAST
     LIMIT 1
)
SELECT max(d.full_date)                                                    AS den,
       CASE WHEN GROUPING(t.day_part_sk) = 1 THEN 'Σ deň' ELSE t.day_part_sk END AS cast_dna,
       CASE WHEN GROUPING(t.hour_label) = 0 THEN t.hour_label
            WHEN GROUPING(t.day_part_sk) = 0 THEN 'Σ časť dňa' ELSE '' END AS hodina,
       sum(f.quantity)                                                     AS predane_ks,
       round(sum(f.revenue_eur), 2)                                        AS trzby_eur
  FROM dwh.fact_theater_sale f
  JOIN top_den      td ON td.detected_date_key = f.detected_date_key
  JOIN dwh.dim_date d  ON d.date_key = f.detected_date_key
  JOIN dwh.dim_time t  ON t.time_key = f.detected_time_key
 GROUP BY ROLLUP (t.day_part_sk, t.hour_label)
 ORDER BY GROUPING(t.day_part_sk),
          CASE t.day_part_sk WHEN 'ráno' THEN 1 WHEN 'dopoludnie' THEN 2 WHEN 'popoludnie' THEN 3
                             WHEN 'večer' THEN 4 ELSE 5 END,
          GROUPING(t.hour_label), t.hour_label;

-- -------------------------------------------------------------------------------------
-- R1-drill c: drill-down do anomálie. Dni mesiaca s čistým záporným predajom (viac vrátených
-- než predaných miest) rozpadneme na predstavenie a kategóriu, aby bolo vidno príčinu.
-- -------------------------------------------------------------------------------------
\echo '=== R1-drill c: DRILL-DOWN anomálie: dni so záporným čistým predajom -> predstavenie -> kategória'
WITH zaporne_dni AS (
    SELECT f.detected_date_key
      FROM dwh.fact_theater_sale f
      JOIN dwh.dim_date d ON d.date_key = f.detected_date_key
     WHERE d.year_month = :'drill_month'
     GROUP BY f.detected_date_key
    HAVING sum(f.quantity) < 0 OR sum(f.revenue_eur) < 0
), detail AS (
    SELECT d.full_date                                   AS den,
           p.title                                       AS predstavenie,
           p.starts_at::date                             AS datum_predstavenia,
           c.category_name                               AS kategoria,
           s.sales_origin                                AS povod,
           sum(f.quantity) FILTER (WHERE f.quantity > 0) AS predane_ks,
           sum(-f.quantity) FILTER (WHERE f.is_return)   AS vratene_ks,
           sum(f.quantity)                               AS cisty_predaj_ks,
           round(sum(f.revenue_eur), 2)                  AS trzby_eur
      FROM dwh.fact_theater_sale f
      JOIN zaporne_dni z           ON z.detected_date_key = f.detected_date_key
      JOIN dwh.dim_date d          ON d.date_key = f.detected_date_key
      JOIN dwh.dim_performance p   ON p.performance_key = f.performance_key
      JOIN dwh.dim_seat_category c ON c.category_key = f.category_key
      JOIN dwh.dim_source s        ON s.source_key = f.source_key
     GROUP BY d.full_date, p.title, p.starts_at, c.category_name, s.sales_origin
    HAVING sum(f.quantity) <> 0
), poradie AS (   -- pre každý deň 10 riadkov s najväčším vplyvom (najviac vrátených)
    SELECT *, row_number() OVER (PARTITION BY den ORDER BY cisty_predaj_ks, trzby_eur) AS rn,
           sum(cisty_predaj_ks) OVER (PARTITION BY den) AS den_spolu_ks
      FROM detail
)
SELECT den, den_spolu_ks, predstavenie, datum_predstavenia, kategoria, povod,
       predane_ks, vratene_ks, cisty_predaj_ks, trzby_eur
  FROM poradie
 WHERE rn <= 10
 ORDER BY den, rn;

-- -------------------------------------------------------------------------------------
-- R2 (roll-up po geografickej hierarchii): predaj leteniek krajina > mesto > trasa.
-- Drill-down = čítanie výsledku zhora nadol (krajina -> mesto -> konkrétna trasa).
-- -------------------------------------------------------------------------------------
\echo '=== R2: ROLL-UP predaja leteniek po geografii (krajina > mesto > trasa)'
SELECT CASE WHEN GROUPING(ao.country) = 1 THEN 'SPOLU' ELSE ao.country END            AS krajina,
       CASE WHEN GROUPING(ao.country) = 1 THEN ''
            WHEN GROUPING(ao.city) = 1 THEN 'Σ krajina' ELSE ao.city END               AS mesto,
       CASE WHEN GROUPING(ao.city) = 1 THEN ''
            WHEN GROUPING(r.route_code) = 1 THEN 'Σ mesto' ELSE r.route_code END       AS trasa,
       count(*)                                                                       AS transakcii,
       sum(f.quantity)                                                                AS leteniek,
       round(sum(f.total_price_eur), 2)                                               AS trzby_eur,
       round(sum(f.total_price_eur) / nullif(sum(f.quantity), 0), 2)                  AS priemerna_cena_eur,
       round(avg(f.days_before_departure), 1)                                         AS predstih_dni
  FROM dwh.fact_flight_sale f
  JOIN dwh.dim_route   r  ON r.route_key = f.route_key
  JOIN dwh.dim_airport ao ON ao.airport_key = r.origin_airport_key
 GROUP BY ROLLUP (ao.country, ao.city, r.route_code)
 ORDER BY ao.country NULLS LAST, ao.city NULLS LAST, r.route_code NULLS LAST;

-- -------------------------------------------------------------------------------------
-- R3 (GROUPING SETS = viac pohľadov naraz): tržby leteniek podľa typu aerolinky,
-- podľa pásma vzdialenosti, podľa oboch a celkový súčet v jednom prechode cez fakt.
-- -------------------------------------------------------------------------------------
\echo '=== R3: GROUPING SETS: typ aerolinky × pásmo vzdialenosti'
SELECT CASE WHEN GROUPING(a.is_low_cost) = 1 THEN '(všetky)'
            WHEN a.is_low_cost THEN 'nízkonákladové' WHEN NOT a.is_low_cost THEN 'klasické'
            ELSE 'neznáme' END                                  AS typ_aerolinky,
       CASE WHEN GROUPING(r.distance_band) = 1 THEN '(všetky)'
            ELSE coalesce(r.distance_band, 'neznáme') END       AS vzdialenost,
       sum(f.quantity)                                          AS leteniek,
       round(sum(f.total_price_eur), 2)                         AS trzby_eur,
       round(sum(f.total_price_eur) / nullif(sum(f.quantity), 0), 2) AS cena_za_letenku
  FROM dwh.fact_flight_sale f
  JOIN dwh.dim_airline a ON a.airline_key = f.airline_key
  JOIN dwh.dim_route   r ON r.route_key = f.route_key
 GROUP BY GROUPING SETS ((a.is_low_cost, r.distance_band), (a.is_low_cost), (r.distance_band), ())
 ORDER BY GROUPING(a.is_low_cost), a.is_low_cost, GROUPING(r.distance_band), r.distance_band;

-- =====================================================================================
-- KVALITA DÁT (podklad pre kapitolu o kvalite dát a pre interpretáciu Q5)
-- =====================================================================================

\echo '=== Q7a: letiská bez súradníc (trasy bez vzdialenosti) podľa počtu pozorovaní'
WITH pouzitie AS (
    SELECT route_key, count(*) AS n FROM dwh.fact_market_flight_obs GROUP BY route_key
    UNION ALL
    SELECT route_key, count(*) FROM dwh.fact_flight_price GROUP BY route_key
)
SELECT a.iata, a.city, sum(u.n) AS pozorovani, count(DISTINCT r.route_key) AS tras
  FROM pouzitie u
  JOIN dwh.dim_route r   ON r.route_key = u.route_key
  JOIN dwh.dim_airport a ON a.airport_key IN (r.origin_airport_key, r.destination_airport_key)
 WHERE a.latitude IS NULL AND a.airport_key > 0
 GROUP BY a.iata, a.city
 ORDER BY pozorovani DESC
 LIMIT 20;

\echo '=== Q7b: rozdelenie cien leteniek podľa zdroja (hľadanie odľahlých hodnôt a chýb meny)'
SELECT s.source_code                                                           AS zdroj,
       f.currency                                                              AS mena,
       f.is_direct                                                             AS priamy,
       count(*)                                                                AS pozorovani,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY f.price_eur)::numeric, 2) AS median_eur,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY f.price_eur)::numeric, 2) AS p95_eur,
       max(f.price_eur)                                                        AS max_eur,
       count(*) FILTER (WHERE f.price_eur > 1000)                              AS nad_1000_eur,
       count(*) FILTER (WHERE f.price_eur IS NULL)                             AS bez_ceny_eur
  FROM dwh.fact_market_flight_obs f
  JOIN dwh.dim_source s ON s.source_key = f.source_key
 GROUP BY s.source_code, f.currency, f.is_direct
 ORDER BY s.source_code, pozorovani DESC;

\echo '=== Q7c: podiel neznámych členov dimenzií vo faktoch (kľúč -1)'
SELECT 'fact_market_flight_obs' AS fakt, count(*) AS riadkov,
       round(100.0 * avg((route_key = -1)::int), 2)   AS bez_trasy_pct,
       round(100.0 * avg((airline_key = -1)::int), 2) AS bez_aerolinky_pct,
       round(100.0 * avg((departure_date_key IS NULL)::int), 2) AS bez_datumu_odletu_pct
  FROM dwh.fact_market_flight_obs
UNION ALL
SELECT 'fact_flight_price', count(*),
       round(100.0 * avg((route_key = -1)::int), 2), round(100.0 * avg((airline_key = -1)::int), 2), 0
  FROM dwh.fact_flight_price;
