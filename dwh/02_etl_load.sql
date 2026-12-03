-- =====================================================================================
-- 02_etl_load.sql: ETL z core.* a lake.* do dátového skladu dwh.*
-- Projekt: Dátové inžinierstvo, tím tuke-krakow
--
-- Vlastnosti:
--   * Idempotentné: opakované spustenie neduplikuje dáta. Dimenzie sa aktualizujú
--     cez INSERT ... ON CONFLICT DO UPDATE (SCD typ 1), fakty majú prirodzený kľúč
--     zo zdroja (UNIQUE) a vkladajú sa cez ON CONFLICT DO NOTHING.
--   * Inkrementálne pre data lake: spracujú sa iba správy lake.message s id väčším
--     ako vodoznak v dwh.etl_watermark (s prekryvom 1000 id kvôli transakciám, ktoré
--     sa potvrdili neskôr; duplicity odstráni obs_hash).
--   * Atomické: celý beh je jedna transakcia (buď sa načíta všetko, alebo nič).
--   * Čistenie: bezpečné prevody (dwh.try_*), oprava formátu času, veľké písmená kódov,
--     kontrola IATA, prepočet mien na EUR podľa ECB, deduplikácia, zjednotenie
--     rôznych formátov tímov 4, 5 a 7 do spoločných faktov.
--
-- Postup:  0. príprava -> 1. dátum a čas -> 2. staging z lake -> 3. dimenzie
--          -> 4. fakty z core -> 5. fakty z lake -> 6. vodoznaky a protokol
--
-- Spustenie:  psql -d krakow_di -f 02_etl_load.sql
-- Úplné prestavanie skladu: znovu spustiť 01_dwh_schema.sql a potom tento skript.
-- =====================================================================================
\set ON_ERROR_STOP on
-- Skript je v UTF-8: na Windows psql inak predpokladá kódovanie konzoly (WIN1251/1250)
-- a slovenské texty by sa uložili/porovnávali poškodené.
\encoding UTF8
\timing on

BEGIN;

-- Časy bez pásma v cudzích dátach sa prevádzajú cez pásmo letiska/divadla; pre všetko
-- ostatné je relácia v UTC, aby výsledok nezávisel od nastavenia klienta.
SET LOCAL timezone = 'UTC';

CREATE TEMP TABLE _run ON COMMIT DROP AS SELECT clock_timestamp() AS started_at;

-- -------------------------------------------------------------------------------------
-- 0. Vodoznaky: rozsah lake.message.id spracovaný v tomto behu
-- -------------------------------------------------------------------------------------
INSERT INTO dwh.etl_watermark (target) VALUES ('lake_flight'), ('lake_theater'), ('lake_message')
ON CONFLICT (target) DO NOTHING;

CREATE TEMP TABLE _wm ON COMMIT DROP AS
SELECT w.target,
       greatest(w.last_id - 1000, 0)                       AS lo,  -- prekryv 1000 id
       (SELECT coalesce(max(id), 0) FROM lake.message)     AS hi
  FROM dwh.etl_watermark w;

-- -------------------------------------------------------------------------------------
-- 1. dim_date (2024–2029) a dim_time (0–23): generované, nezávislé od zdrojov
-- -------------------------------------------------------------------------------------
WITH d AS (
    SELECT gs::date AS dt FROM generate_series('2024-01-01'::date, '2029-12-31'::date, '1 day') gs
), holidays AS (                              -- poľské štátne sviatky
    SELECT make_date(y, m, dd) AS dt
      FROM generate_series(2024, 2029) y,
           (VALUES (1,1),(1,6),(5,1),(5,3),(8,15),(11,1),(11,11),(12,25),(12,26)) v(m, dd)
    UNION
    SELECT dwh.easter_sunday(y) + o
      FROM generate_series(2024, 2029) y, (VALUES (0),(1),(49),(60)) v(o)  -- VN nedeľa, pondelok, Turíce, Božie telo
)
INSERT INTO dwh.dim_date (date_key, full_date, day_of_month, day_of_week, day_name_sk, is_weekend,
                          is_holiday_pl, iso_week, iso_year, month, month_name_sk, quarter, year, year_month)
SELECT to_char(dt, 'YYYYMMDD')::int,
       dt,
       extract(day FROM dt),
       extract(isodow FROM dt),
       (ARRAY['pondelok','utorok','streda','štvrtok','piatok','sobota','nedeľa'])[extract(isodow FROM dt)],
       extract(isodow FROM dt) IN (6, 7),
       dt IN (SELECT dt FROM holidays),
       extract(week FROM dt),
       extract(isoyear FROM dt),
       extract(month FROM dt),
       (ARRAY['január','február','marec','apríl','máj','jún','júl','august',
              'september','október','november','december'])[extract(month FROM dt)],
       extract(quarter FROM dt),
       extract(year FROM dt),
       to_char(dt, 'YYYY-MM')
  FROM d
ON CONFLICT (date_key) DO UPDATE      -- aj texty: opraví prípadné poškodené kódovanie z minulých behov
   SET is_holiday_pl = EXCLUDED.is_holiday_pl, day_name_sk = EXCLUDED.day_name_sk,
       month_name_sk = EXCLUDED.month_name_sk;

INSERT INTO dwh.dim_time (time_key, hour_label, day_part_sk)
SELECT h,
       lpad(h::text, 2, '0') || ':00–' || lpad(h::text, 2, '0') || ':59',
       CASE WHEN h < 5 THEN 'noc' WHEN h < 9 THEN 'ráno' WHEN h < 12 THEN 'dopoludnie'
            WHEN h < 18 THEN 'popoludnie' WHEN h < 22 THEN 'večer' ELSE 'noc' END
  FROM generate_series(0, 23) h
ON CONFLICT (time_key) DO UPDATE SET hour_label = EXCLUDED.hour_label, day_part_sk = EXCLUDED.day_part_sk;

-- -------------------------------------------------------------------------------------
-- 2. Neznáme členy dimenzií (kľúč -1) a referenčné dáta (letiská, aerolinky, divadlá)
-- -------------------------------------------------------------------------------------
INSERT INTO dwh.dim_airport (airport_key, iata, airport_name, city, country)
OVERRIDING SYSTEM VALUE VALUES (-1, '???', 'Neznáme letisko', 'Neznáme', 'Neznáme')
ON CONFLICT (airport_key) DO UPDATE SET airport_name = EXCLUDED.airport_name, city = EXCLUDED.city, country = EXCLUDED.country;
INSERT INTO dwh.dim_airline (airline_key, airline_code, airline_name)
OVERRIDING SYSTEM VALUE VALUES (-1, '??', 'Neznáma spoločnosť')
ON CONFLICT (airline_key) DO UPDATE SET airline_name = EXCLUDED.airline_name;
INSERT INTO dwh.dim_route (route_key, origin_airport_key, destination_airport_key, route_code)
OVERRIDING SYSTEM VALUE VALUES (-1, -1, -1, '???-???')
ON CONFLICT (route_key) DO NOTHING;
INSERT INTO dwh.dim_source (source_key, source_code, team, domain, description)
OVERRIDING SYSTEM VALUE VALUES (-1, '?', '?', 'mixed', 'Neznámy zdroj')
ON CONFLICT (source_key) DO UPDATE SET description = EXCLUDED.description;
INSERT INTO dwh.dim_theater (theater_key, theater_code, theater_name, team)
OVERRIDING SYSTEM VALUE VALUES (-1, '?', 'Neznáme divadlo', '?')
ON CONFLICT (theater_key) DO UPDATE SET theater_name = EXCLUDED.theater_name;
INSERT INTO dwh.dim_performance (performance_key, performance_nk, theater_key, title)
OVERRIDING SYSTEM VALUE VALUES (-1, '?', -1, 'Neznáme predstavenie')
ON CONFLICT (performance_key) DO UPDATE SET title = EXCLUDED.title;
INSERT INTO dwh.dim_seat_category (category_key, category_name)
OVERRIDING SYSTEM VALUE VALUES (-1, '(bez kategórie)')
ON CONFLICT (category_key) DO UPDATE SET category_name = EXCLUDED.category_name;

-- Referenčný číselník letísk: naše trasy + letiská, ktoré používajú iné tímy.
INSERT INTO dwh.dim_airport (iata, airport_name, city, country, timezone, latitude, longitude, is_krakow)
SELECT v.iata, v.name, v.city, v.country, v.tz, v.lat, v.lon, v.iata = 'KRK'
  FROM (VALUES
    ('KRK','Kraków John Paul II','Kraków','Poľsko','Europe/Warsaw',50.0777,19.7848),
    ('WAW','Warszawa Chopin','Varšava','Poľsko','Europe/Warsaw',52.1657,20.9671),
    ('WMI','Warszawa Modlin','Varšava','Poľsko','Europe/Warsaw',52.4511,20.6518),
    ('GDN','Gdańsk Lech Wałęsa','Gdansk','Poľsko','Europe/Warsaw',54.3776,18.4662),
    ('KTW','Katowice','Katovice','Poľsko','Europe/Warsaw',50.4743,19.0800),
    ('ARN','Stockholm Arlanda','Štokholm','Švédsko','Europe/Stockholm',59.6519,17.9186),
    ('NYO','Stockholm Skavsta','Štokholm','Švédsko','Europe/Stockholm',58.7886,16.9122),
    ('GOT','Göteborg Landvetter','Göteborg','Švédsko','Europe/Stockholm',57.6628,12.2798),
    ('BGY','Milano Bergamo','Bergamo','Taliansko','Europe/Rome',45.6739,9.7042),
    ('MXP','Milano Malpensa','Miláno','Taliansko','Europe/Rome',45.6306,8.7281),
    ('LIN','Milano Linate','Miláno','Taliansko','Europe/Rome',45.4451,9.2767),
    ('FCO','Roma Fiumicino','Rím','Taliansko','Europe/Rome',41.8003,12.2389),
    ('CIA','Roma Ciampino','Rím','Taliansko','Europe/Rome',41.7994,12.5949),
    ('NAP','Napoli','Neapol','Taliansko','Europe/Rome',40.8860,14.2908),
    ('VCE','Venezia Marco Polo','Benátky','Taliansko','Europe/Rome',45.5053,12.3519),
    ('BLQ','Bologna','Bologna','Taliansko','Europe/Rome',44.5354,11.2887),
    ('PSA','Pisa','Pisa','Taliansko','Europe/Rome',43.6839,10.3927),
    ('CTA','Catania','Catania','Taliansko','Europe/Rome',37.4668,15.0664),
    ('PMO','Palermo','Palermo','Taliansko','Europe/Rome',38.1760,13.0910),
    ('BRI','Bari','Bari','Taliansko','Europe/Rome',41.1389,16.7606),
    ('CPH','København Kastrup','Kodaň','Dánsko','Europe/Copenhagen',55.6181,12.6561),
    ('BLL','Billund','Billund','Dánsko','Europe/Copenhagen',55.7403,9.1518),
    ('BRU','Brussels Zaventem','Brusel','Belgicko','Europe/Brussels',50.9014,4.4844),
    ('CRL','Brussels South Charleroi','Charleroi','Belgicko','Europe/Brussels',50.4592,4.4538),
    ('OSL','Oslo Gardermoen','Oslo','Nórsko','Europe/Oslo',60.1939,11.1004),
    ('TRF','Sandefjord Torp','Oslo (Torp)','Nórsko','Europe/Oslo',59.1867,10.2586),
    ('BCN','Barcelona El Prat','Barcelona','Španielsko','Europe/Madrid',41.2974,2.0833),
    ('GRO','Girona-Costa Brava','Girona','Španielsko','Europe/Madrid',41.9010,2.7605),
    ('REU','Reus','Reus','Španielsko','Europe/Madrid',41.1474,1.1672),
    ('IBZ','Ibiza','Ibiza','Španielsko','Europe/Madrid',38.8729,1.3731),
    ('TFS','Tenerife South','Tenerife','Španielsko','Atlantic/Canary',28.0445,-16.5725),
    ('LPA','Gran Canaria','Las Palmas','Španielsko','Atlantic/Canary',27.9319,-15.3866),
    ('BVA','Paris Beauvais','Paríž','Francúzsko','Europe/Paris',49.4544,2.1128),
    ('MAD','Madrid Barajas','Madrid','Španielsko','Europe/Madrid',40.4983,-3.5676),
    ('ALC','Alicante-Elche','Alicante','Španielsko','Europe/Madrid',38.2822,-0.5582),
    ('AGP','Málaga','Málaga','Španielsko','Europe/Madrid',36.6749,-4.4991),
    ('PMI','Palma de Mallorca','Palma','Španielsko','Europe/Madrid',39.5517,2.7388),
    ('SVQ','Sevilla','Sevilla','Španielsko','Europe/Madrid',37.4180,-5.8931),
    ('VLC','Valencia','Valencia','Španielsko','Europe/Madrid',39.4893,-0.4816),
    ('VIE','Wien Schwechat','Viedeň','Rakúsko','Europe/Vienna',48.1103,16.5697),
    ('LTN','London Luton','Londýn','Spojené kráľovstvo','Europe/London',51.8747,-0.3683),
    ('STN','London Stansted','Londýn','Spojené kráľovstvo','Europe/London',51.8850,0.2350),
    ('LGW','London Gatwick','Londýn','Spojené kráľovstvo','Europe/London',51.1537,-0.1821),
    ('LHR','London Heathrow','Londýn','Spojené kráľovstvo','Europe/London',51.4700,-0.4543),
    ('EDI','Edinburgh','Edinburgh','Spojené kráľovstvo','Europe/London',55.9500,-3.3725),
    ('MAN','Manchester','Manchester','Spojené kráľovstvo','Europe/London',53.3537,-2.2750),
    ('BHX','Birmingham','Birmingham','Spojené kráľovstvo','Europe/London',52.4539,-1.7480),
    ('DUB','Dublin','Dublin','Írsko','Europe/Dublin',53.4213,-6.2701),
    ('EIN','Eindhoven','Eindhoven','Holandsko','Europe/Amsterdam',51.4501,5.3745),
    ('AMS','Amsterdam Schiphol','Amsterdam','Holandsko','Europe/Amsterdam',52.3105,4.7683),
    ('MLA','Malta International','Luqa','Malta','Europe/Malta',35.8575,14.4775),
    ('PRG','Praha Václav Havel','Praha','Česko','Europe/Prague',50.1008,14.2600),
    ('BTS','Bratislava M. R. Štefánik','Bratislava','Slovensko','Europe/Bratislava',48.1702,17.2127),
    ('KSC','Košice','Košice','Slovensko','Europe/Bratislava',48.6631,21.2411),
    ('BUD','Budapest Liszt Ferenc','Budapešť','Maďarsko','Europe/Budapest',47.4298,19.2611),
    ('CDG','Paris Charles de Gaulle','Paríž','Francúzsko','Europe/Paris',49.0097,2.5479),
    ('ORY','Paris Orly','Paríž','Francúzsko','Europe/Paris',48.7262,2.3652),
    ('FRA','Frankfurt am Main','Frankfurt','Nemecko','Europe/Berlin',50.0379,8.5622),
    ('MUC','München','Mníchov','Nemecko','Europe/Berlin',48.3538,11.7861),
    ('BER','Berlin Brandenburg','Berlín','Nemecko','Europe/Berlin',52.3667,13.5033),
    ('HAM','Hamburg','Hamburg','Nemecko','Europe/Berlin',53.6304,9.9882),
    ('DUS','Düsseldorf','Düsseldorf','Nemecko','Europe/Berlin',51.2895,6.7668),
    ('CGN','Köln/Bonn','Kolín','Nemecko','Europe/Berlin',50.8659,7.1427),
    ('ZRH','Zürich','Zürich','Švajčiarsko','Europe/Zurich',47.4582,8.5555),
    ('GVA','Genève','Ženeva','Švajčiarsko','Europe/Zurich',46.2381,6.1090),
    ('LIS','Lisboa Humberto Delgado','Lisabon','Portugalsko','Europe/Lisbon',38.7742,-9.1342),
    ('OPO','Porto','Porto','Portugalsko','Europe/Lisbon',41.2481,-8.6814),
    ('ATH','Athens Eleftherios Venizelos','Atény','Grécko','Europe/Athens',37.9364,23.9445),
    ('HEL','Helsinki-Vantaa','Helsinki','Fínsko','Europe/Helsinki',60.3172,24.9633),
    ('RIX','Riga','Riga','Lotyšsko','Europe/Riga',56.9236,23.9711),
    ('TLV','Tel Aviv Ben Gurion','Tel Aviv','Izrael','Asia/Jerusalem',32.0114,34.8867),
    ('IST','Istanbul','Istanbul','Turecko','Europe/Istanbul',41.2753,28.7519),
    ('SAW','Istanbul Sabiha Gökçen','Istanbul','Turecko','Europe/Istanbul',40.8986,29.3092),
    ('OTP','București Henri Coandă','Bukurešť','Rumunsko','Europe/Bucharest',44.5711,26.0850),
    ('SOF','Sofia','Sofia','Bulharsko','Europe/Sofia',42.6967,23.4114),
    -- doplnené podľa Q7a (letiská z dát iných tímov bez súradníc)
    ('LPL','Liverpool John Lennon','Liverpool','Spojené kráľovstvo','Europe/London',53.3336,-2.8497),
    ('EMA','East Midlands','Nottingham','Spojené kráľovstvo','Europe/London',52.8311,-1.3281),
    ('LIL','Lille','Lille','Francúzsko','Europe/Paris',50.5633,3.0897),
    ('VNO','Vilnius','Vilnius','Litva','Europe/Vilnius',54.6341,25.2858),
    ('IAS','Iași','Iași','Rumunsko','Europe/Bucharest',47.1785,27.6206),
    ('RMO','Chișinău','Kišiňov','Moldavsko','Europe/Chisinau',46.9277,28.9310),
    ('AYT','Antalya','Antalya','Turecko','Europe/Istanbul',36.8987,30.8005),
    ('TBS','Tbilisi','Tbilisi','Gruzínsko','Asia/Tbilisi',41.6692,44.9547),
    ('KUT','Kutaisi','Kutaisi','Gruzínsko','Asia/Tbilisi',42.1767,42.4826),
    ('EVN','Jerevan Zvartnots','Jerevan','Arménsko','Asia/Yerevan',40.1473,44.3959),
    ('TAS','Taškent','Taškent','Uzbekistan','Asia/Tashkent',41.2579,69.2812),
    -- kódy miest (metropolitné oblasti, nie letiská): súradnice centra mesta
    ('LON','Londýn (všetky letiská)','Londýn','Spojené kráľovstvo','Europe/London',51.5074,-0.1278),
    ('PAR','Paríž (všetky letiská)','Paríž','Francúzsko','Europe/Paris',48.8566,2.3522),
    ('MIL','Miláno (všetky letiská)','Miláno','Taliansko','Europe/Rome',45.4642,9.1900),
    ('ROM','Rím (všetky letiská)','Rím','Taliansko','Europe/Rome',41.9028,12.4964),
    ('STO','Štokholm (všetky letiská)','Štokholm','Švédsko','Europe/Stockholm',59.3293,18.0686),
    ('BUH','Bukurešť (všetky letiská)','Bukurešť','Rumunsko','Europe/Bucharest',44.4268,26.1025),
    ('BAK','Baku (všetky letiská)','Baku','Azerbajdžan','Asia/Baku',40.4093,49.8671),
    ('NYC','New York (všetky letiská)','New York','USA','America/New_York',40.7128,-74.0060),
    ('YTO','Toronto (všetky letiská)','Toronto','Kanada','America/Toronto',43.6532,-79.3832)
  ) v(iata, name, city, country, tz, lat, lon)
ON CONFLICT (iata) DO UPDATE
   SET airport_name = EXCLUDED.airport_name, city = EXCLUDED.city, country = EXCLUDED.country,
       timezone = EXCLUDED.timezone, latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude,
       is_krakow = EXCLUDED.is_krakow;

-- Referenčný číselník leteckých spoločností (kód, názov, nízkonákladová).
INSERT INTO dwh.dim_airline (airline_code, airline_name, is_low_cost)
SELECT * FROM (VALUES
    ('FR','Ryanair',true), ('RK','Ryanair UK',true), ('AL','Malta Air',true),
    ('W6','Wizz Air',true), ('W4','Wizz Air Malta',true), ('W9','Wizz Air UK',true),
    ('U2','easyJet',true), ('EC','easyJet Europe',true), ('DY','Norwegian',true),
    ('D8','Norwegian Air Sweden',true), ('VY','Vueling',true), ('V7','Volotea',true),
    ('HV','Transavia',true), ('TO','Transavia France',true), ('EW','Eurowings',true),
    ('LS','Jet2',true), ('PC','Pegasus',true), ('QS','Smartwings',true),
    ('LO','LOT Polish Airlines',false), ('SK','SAS',false), ('LH','Lufthansa',false),
    ('OS','Austrian Airlines',false), ('LX','Swiss',false), ('SN','Brussels Airlines',false),
    ('KL','KLM',false), ('AF','Air France',false), ('BA','British Airways',false),
    ('EI','Aer Lingus',false), ('IB','Iberia',false), ('AZ','ITA Airways',false),
    ('TP','TAP Air Portugal',false), ('A3','Aegean Airlines',false), ('AY','Finnair',false),
    ('BT','airBaltic',false), ('TK','Turkish Airlines',false), ('KM','KM Malta Airlines',false),
    ('OK','Czech Airlines',false), ('LY','El Al',false)
) v(code, name, lcc)
ON CONFLICT (airline_code) DO UPDATE
   SET airline_name = EXCLUDED.airline_name, is_low_cost = EXCLUDED.is_low_cost;

-- Divadlá. Mestá tímov 4 a 5 sú odvodené z ich letových cieľov (DUB, PRG): PREDPOKLAD,
-- názov divadla tieto tímy v dátach neuvádzajú.
INSERT INTO dwh.dim_theater (theater_code, theater_name, city, country, timezone, team, is_own)
VALUES ('slowacki-krakow', 'Teatr im. Juliusza Słowackiego', 'Kraków', 'Poľsko', 'Europe/Warsaw', 'tuke-krakow', true),
       ('team_4:dublin', 'Divadlo tímu 4 (názov neuvádzajú)', 'Dublin', 'Írsko', 'Europe/Dublin', 'team_4', false),
       ('team_5:praha', 'Divadlo tímu 5 (názov neuvádzajú)', 'Praha', 'Česko', 'Europe/Prague', 'team_5', false)
ON CONFLICT (theater_code) DO UPDATE
   SET theater_name = EXCLUDED.theater_name, city = EXCLUDED.city, country = EXCLUDED.country,
       timezone = EXCLUDED.timezone;

-- Kód aerolinky z názvu, kódu alebo čísla letu. Pre cudzie dáta sa prijme iba kód, ktorý
-- je v číselníku (inak -1), aby šum zo scrapingu (napr. 'FL STN-PRG-300') neplodil firmy.
CREATE TEMP TABLE _airline_lookup ON COMMIT DROP AS
SELECT airline_key, airline_code, lower(airline_name) AS name_lc FROM dwh.dim_airline WHERE airline_key > 0;

-- -------------------------------------------------------------------------------------
-- 3. Staging: rozbalenie a normalizácia správ iných tímov z lake.message
--    (iba nové správy podľa vodoznaku; naše vlastné správy tuke-krakow sa berú z core)
-- -------------------------------------------------------------------------------------

-- 3a. Letenky: tím 5 (S3), tím 7 (SSE), tím 4 (REST)
CREATE TEMP TABLE _stg_flight ON COMMIT DROP AS
WITH w AS (SELECT lo, hi FROM _wm WHERE target = 'lake_flight'),
t5 AS (     -- tím 5: objekt S3 = pole {metadata, payload}; polia sa medzi scrapermi líšia
    SELECT m.id AS msg_id, m.received_at, 'team_5'::text AS team, 's3'::text AS channel,
           coalesce(e->'metadata'->>'scraper_id', 'unknown') AS provider,
           e AS item,
           e->'payload'->>'origin' AS origin,
           e->'payload'->>'destination' AS destination,
           coalesce(e->'payload'->>'departure_time', e->'payload'->>'departureTime') AS dep_txt,
           e->'payload'->>'airline' AS airline_txt,
           coalesce(e->'payload'->>'flight_number', e->'payload'->>'flightNumber') AS flight_txt,
           e->'payload'->>'price' AS price_txt,
           e->'payload'->>'currency' AS currency,
           NULL::text AS seats_txt,
           e->'payload'->>'tickets_sold' AS sold_txt,
           NULL::text AS is_sold_txt,
           e->'payload'->>'is_direct' AS direct_txt,
           coalesce(e->'metadata'->>'scraped_at_utc', e->'payload'->>'scraped_at') AS observed_txt
      FROM lake.message m, w
     CROSS JOIN LATERAL jsonb_array_elements(
           CASE WHEN jsonb_typeof(m.payload_json) = 'array' THEN m.payload_json ELSE '[]'::jsonb END) e
     WHERE m.team = 'team_5' AND m.channel = 's3' AND m.id > w.lo AND m.id <= w.hi
),
t7_rows AS ( -- tím 7: SSE snapshot (rows[]) aj change (record)
    SELECT m.id, m.received_at, x AS r
      FROM lake.message m, w
     CROSS JOIN LATERAL jsonb_array_elements(
           CASE WHEN jsonb_typeof(m.payload_json->'rows') = 'array' THEN m.payload_json->'rows' ELSE '[]'::jsonb END) x
     WHERE m.team = 'team_7' AND m.channel = 'sse' AND m.source_ref->>'event' = 'snapshot'
       AND m.id > w.lo AND m.id <= w.hi
    UNION ALL
    SELECT m.id, m.received_at,
           m.payload_json->'record' || jsonb_build_object('source_table',
               coalesce(m.payload_json->'record'->>'source_table', m.payload_json->>'table'))
      FROM lake.message m, w
     WHERE m.team = 'team_7' AND m.channel = 'sse' AND m.source_ref->>'event' = 'change'
       AND jsonb_typeof(m.payload_json->'record') = 'object'
       AND m.id > w.lo AND m.id <= w.hi
),
t7 AS (      -- tabuľky db1/db3/db4 majú rôzne stĺpce; detaily sú pri db3/db4 vnorené v details
    SELECT id, received_at, 'team_7', 'sse', r->>'source_table', r,
           coalesce(r->>'origin', r->'details'->>'origin', r->'details'->>'origin_airport'),
           coalesce(r->>'destination', r->'details'->>'destination', r->'details'->>'destination_airport'),
           coalesce(r->>'departure_at', r->'details'->>'departure_at'),
           coalesce(r->>'marketing_carrier', r->'details'->'marketing_carrier'->>'iata',
                    r->'details'->'marketing_carrier'->>'code'),
           coalesce(r->>'flight_number', r->'details'->>'flight_number'),
           coalesce(r->>'price_amount', r->>'price'),
           r->>'currency',
           coalesce(r->>'seats_available', r->'details'->>'available_seats'),
           NULL,
           r->>'is_sold',
           NULL,
           coalesce(r->>'observed_at', received_at::text)
      FROM t7_rows
     WHERE r->>'source_table' LIKE '%observations'
),
t4 AS (      -- tím 4: {team, flights:[...]}, vždy iba posledná dávka
    SELECT m.id, m.received_at, 'team_4', 'rest_flights', NULL, f,
           f->>'origin', f->>'destination', f->>'departure_at', f->>'airline', f->>'flight_number',
           f->>'price', coalesce(f->>'currency', 'EUR'), NULL, NULL, NULL, NULL, m.received_at::text
      FROM lake.message m, w
     CROSS JOIN LATERAL jsonb_array_elements(
           CASE WHEN jsonb_typeof(m.payload_json->'flights') = 'array' THEN m.payload_json->'flights' ELSE '[]'::jsonb END) f
     WHERE m.team = 'team_4' AND m.channel = 'rest_flights' AND m.id > w.lo AND m.id <= w.hi
),
u AS (SELECT * FROM t5 UNION ALL SELECT * FROM t7 UNION ALL SELECT * FROM t4)
SELECT u.msg_id, u.received_at, u.team, u.channel, u.provider,
       u.team || '/' || u.channel || coalesce('/' || u.provider, '')               AS source_code,
       md5(u.team || '|' || coalesce(u.provider, '') || '|' || u.item::text)       AS obs_hash,
       CASE WHEN upper(btrim(u.origin)) ~ '^[A-Z]{3}$' THEN upper(btrim(u.origin)) END           AS origin,
       CASE WHEN upper(btrim(u.destination)) ~ '^[A-Z]{3}$' THEN upper(btrim(u.destination)) END AS destination,
       u.dep_txt,
       u.airline_txt,
       nullif(regexp_replace(upper(btrim(u.flight_txt)), '\s+', '', 'g'), '')       AS flight_number,
       round(dwh.try_num(u.price_txt), 2)                                          AS price,
       CASE WHEN upper(btrim(u.currency)) ~ '^[A-Z]{3}$' THEN upper(btrim(u.currency)) END       AS currency,
       dwh.try_int(u.seats_txt)                                                    AS seats_available,
       dwh.try_int(u.sold_txt)                                                     AS tickets_sold,
       dwh.try_bool(u.is_sold_txt)                                                 AS is_sold,
       dwh.try_bool(u.direct_txt)                                                  AS is_direct,
       coalesce(dwh.try_ts(u.observed_txt), u.received_at)                         AS observed_at
  FROM u;

-- 3b. Divadlo: tím 4 (REST, dva pohľady), tím 7 (REST, zóny), tím 5 (webhook)
CREATE TEMP TABLE _stg_theater ON COMMIT DROP AS
WITH w AS (SELECT lo, hi FROM _wm WHERE target = 'lake_theater'),
t4 AS (      -- tím 4: pole riadkov; availability má event_name, tickets_sold má event
    SELECT m.id AS msg_id, m.received_at, 'team_4'::text AS team, 'rest_theatre'::text AS channel,
           CASE WHEN x ? 'event_name' THEN 'availability' ELSE 'tickets_sold' END AS provider,
           x::text AS item_txt,
           'team_4:dublin'::text AS theater_code, NULL::text AS venue,
           coalesce(x->>'event_name', x->>'event') AS title,
           coalesce(x->>'performance_datetime', x->>'performance_date') AS starts_txt,
           NULL::text AS perf_id,              -- kľúč z názvu + času (spája oba pohľady)
           CASE WHEN x ? 'event_name'
                THEN nullif(concat_ws(' / ', x->>'price_band_name', x->>'ticket_type_name'), '') END AS category,
           x->>'available' AS seats_txt,
           coalesce(x->>'price', x->>'ticket_price') AS price_txt,
           coalesce(x->>'currency', 'EUR') AS currency,
           x->>'tickets_sold' AS sold_txt,
           NULL::text AS is_sold_txt,
           NULL::text AS status,
           coalesce(x->>'checked_at', m.received_at::text) AS observed_txt
      FROM lake.message m, w
     CROSS JOIN LATERAL jsonb_array_elements(
           CASE WHEN jsonb_typeof(m.payload_json) = 'array' THEN m.payload_json ELSE '[]'::jsonb END) x
     WHERE m.team = 'team_4' AND m.channel = 'rest_theatre' AND m.id > w.lo AND m.id <= w.hi
),
t7 AS (      -- tím 7: snímka predstavenia × zóna; cena = najnižšia neabonentská tarifa zóny
    SELECT m.id, m.received_at, 'team_7', 'rest', 'ticket_snapshots',
           d::text || coalesce(z::text, ''),
           'team_7:' || lower(coalesce(d->>'venue', 'neznáme')), d->>'venue',
           d->>'event_title', d->>'starts_at', d->>'performance_id',
           z->>'name',
           coalesce(z->>'available', CASE WHEN z IS NULL THEN d->>'available_total' END),
           (SELECT (min(dwh.try_num(t->>'price_cents')) / 100)::text
              FROM jsonb_array_elements(coalesce(z->'tariffs', '[]'::jsonb)) t
             WHERE dwh.try_num(t->>'price_cents') > 0 AND coalesce(t->>'is_subscription', 'false') <> 'true'),
           d->>'currency', NULL, d->>'is_sold', NULL,
           coalesce(d->>'captured_at', m.received_at::text)
      FROM lake.message m, w
     CROSS JOIN LATERAL jsonb_array_elements(
           CASE WHEN jsonb_typeof(m.payload_json->'data') = 'array' THEN m.payload_json->'data' ELSE '[]'::jsonb END) d
      LEFT JOIN LATERAL jsonb_array_elements(
           CASE WHEN jsonb_typeof(d->'zones') = 'array' THEN d->'zones' ELSE '[]'::jsonb END) z ON true
     WHERE m.team = 'team_7' AND m.channel = 'rest' AND m.id > w.lo AND m.id <= w.hi
),
t5 AS (      -- tím 5: telo webhooku je objekt (alebo pole objektov)
    SELECT m.id, m.received_at, 'team_5', 'webhook', NULL,
           x::text,
           'team_5:praha', NULL, x->>'title', NULL, x->>'event_id',
           NULL, x->>'seats_remaining', NULL, NULL, x->>'tickets_sold', NULL, x->>'status',
           coalesce(x->>'update_timestamp', m.received_at::text)
      FROM lake.message m, w
     CROSS JOIN LATERAL jsonb_array_elements(
           CASE jsonb_typeof(m.payload_json) WHEN 'array' THEN m.payload_json
                                             WHEN 'object' THEN jsonb_build_array(m.payload_json)
                                             ELSE '[]'::jsonb END) x
     WHERE m.team = 'team_5' AND m.channel = 'webhook' AND m.id > w.lo AND m.id <= w.hi
),
u AS (SELECT * FROM t4 UNION ALL SELECT * FROM t7 UNION ALL SELECT * FROM t5),
tz AS (      -- pásmo divadla (časy bez offsetu sú miestne)
    SELECT u.*, coalesce(th.timezone, CASE u.team WHEN 'team_7' THEN 'Europe/Rome' END, 'UTC') AS theater_tz
      FROM u LEFT JOIN dwh.dim_theater th ON th.theater_code = u.theater_code
)
SELECT tz.msg_id, tz.received_at, tz.team, tz.channel, tz.provider,
       tz.team || '/' || tz.channel || coalesce('/' || tz.provider, '')            AS source_code,
       md5(tz.team || '|' || coalesce(tz.provider, '') || '|' || tz.item_txt)      AS obs_hash,
       tz.theater_code, tz.venue, tz.theater_tz,
       nullif(btrim(tz.title), '')                                                AS title,
       dwh.try_ts(tz.starts_txt, tz.theater_tz)                                   AS starts_at,
       CASE WHEN tz.perf_id IS NOT NULL THEN tz.team || ':' || tz.perf_id
            ELSE tz.team || ':' || md5(lower(btrim(coalesce(tz.title, ''))) || '|' || coalesce(tz.starts_txt, ''))
       END                                                                        AS performance_nk,
       nullif(btrim(tz.category), '')                                             AS category,
       dwh.try_int(tz.seats_txt)                                                  AS seats_available,
       round(dwh.try_num(tz.price_txt), 2)                                        AS price,
       CASE WHEN upper(btrim(tz.currency)) ~ '^[A-Z]{3}$' THEN upper(btrim(tz.currency)) END AS currency,
       dwh.try_int(tz.sold_txt)                                                   AS tickets_sold,
       dwh.try_bool(tz.is_sold_txt)                                               AS is_sold,
       tz.status,
       coalesce(dwh.try_ts(tz.observed_txt), tz.received_at)                      AS observed_at
  FROM tz;

-- -------------------------------------------------------------------------------------
-- 4. Dimenzie (upsert = SCD typ 1)
-- -------------------------------------------------------------------------------------

-- 4a. Letiská neznáme z číselníka (z core aj z lake): vložia sa s IATA, bez mena/súradníc.
INSERT INTO dwh.dim_airport (iata, is_krakow)
SELECT DISTINCT code, code = 'KRK'
  FROM (SELECT upper(origin_iata) code FROM core.flight_offer
        UNION SELECT upper(destination_iata) FROM core.flight_offer
        UNION SELECT origin FROM _stg_flight
        UNION SELECT destination FROM _stg_flight) a
 WHERE code ~ '^[A-Z]{3}$'
ON CONFLICT (iata) DO NOTHING;

-- 4b. Aerolinky z našich dát (dôveryhodný zdroj): neznámy kód sa doplní do číselníka.
INSERT INTO dwh.dim_airline (airline_code, airline_name)
SELECT DISTINCT upper(btrim(airline_iata)), upper(btrim(airline_iata))
  FROM core.flight_offer
 WHERE btrim(airline_iata) ~* '^[A-Z0-9]{2,3}$'
ON CONFLICT (airline_code) DO NOTHING;

-- Kľúč aerolinky pre staging lake (podľa názvu, kódu alebo predpony čísla letu).
ALTER TABLE _stg_flight ADD COLUMN airline_key integer;
UPDATE _stg_flight s
   SET airline_key = coalesce(
         (SELECT a.airline_key FROM _airline_lookup a WHERE a.name_lc = lower(btrim(s.airline_txt)) LIMIT 1),
         (SELECT a.airline_key FROM _airline_lookup a WHERE a.airline_code = upper(btrim(s.airline_txt))),
         (SELECT a.airline_key FROM _airline_lookup a
           WHERE a.airline_code = substring(s.flight_number FROM '^([A-Z][A-Z0-9]|[0-9][A-Z])[0-9]')),
         -1);

-- 4c. Trasy (z našich ponúk aj z lake) so vzdialenosťou podľa súradníc letísk.
INSERT INTO dwh.dim_route (origin_airport_key, destination_airport_key, route_code,
                           distance_km, distance_band, is_to_krakow)
SELECT o.airport_key, d.airport_key, o.iata || '-' || d.iata, km,
       CASE WHEN km IS NULL THEN NULL WHEN km < 1000 THEN 'do 1000 km'
            WHEN km < 1500 THEN '1000–1500 km' ELSE 'nad 1500 km' END,
       d.iata = 'KRK'
  FROM (SELECT upper(origin_iata) org, upper(destination_iata) dst FROM core.flight_offer
        UNION SELECT origin, destination FROM _stg_flight WHERE origin IS NOT NULL AND destination IS NOT NULL) p
  JOIN dwh.dim_airport o ON o.iata = p.org
  JOIN dwh.dim_airport d ON d.iata = p.dst
 CROSS JOIN LATERAL (SELECT dwh.haversine_km(o.latitude, o.longitude, d.latitude, d.longitude) AS km) x
ON CONFLICT (route_code) DO UPDATE
   SET distance_km = coalesce(EXCLUDED.distance_km, dim_route.distance_km),
       distance_band = coalesce(EXCLUDED.distance_band, dim_route.distance_band);

-- Vzdialenosť doplniť aj starším trasám, ak medzičasom pribudli súradnice letiska v číselníku.
UPDATE dwh.dim_route r
   SET distance_km = x.km,
       distance_band = CASE WHEN x.km < 1000 THEN 'do 1000 km' WHEN x.km < 1500 THEN '1000–1500 km'
                            ELSE 'nad 1500 km' END
  FROM dwh.dim_airport o, dwh.dim_airport d,
       LATERAL (SELECT dwh.haversine_km(o.latitude, o.longitude, d.latitude, d.longitude) AS km) x
 WHERE r.distance_km IS NULL AND r.route_key > 0
   AND o.airport_key = r.origin_airport_key AND d.airport_key = r.destination_airport_key
   AND x.km IS NOT NULL;

-- 4d. Zdroje dát: známe zdroje s popisom + všetky, ktoré sa objavili v dátach.
INSERT INTO dwh.dim_source (source_code, team, channel, provider, domain, sales_origin, is_own, description)
SELECT * FROM (VALUES
    ('tuke-krakow/core/travelpayouts','tuke-krakow','core','travelpayouts','flights','none',true,'Travelpayouts (Aviasales Data API), náš zberač, každých 6 h'),
    ('tuke-krakow/core/ryanair','tuke-krakow','core','ryanair','flights','none',true,'Ryanair Fare Finder API, náš zberač, každých 12 h'),
    ('tuke-krakow/core/slowacki','tuke-krakow','core','slowacki','theater','real',true,'Teatr Słowackiego: snímky dostupnosti, predaje zistené z rozdielu snímok'),
    ('tuke-krakow/generator/flights','tuke-krakow','generator','flights','flights','simulated',true,'Náš generátor predaja leteniek (každých 5 min)'),
    ('tuke-krakow/generator/theater','tuke-krakow','generator','theater','theater','simulated',true,'Náš generátor predaja vstupeniek'),
    ('team_4/rest_flights','team_4','rest_flights',NULL,'flights','none',false,'Tím 4: FastAPI, iba posledná dávka letov'),
    ('team_4/rest_theatre/availability','team_4','rest_theatre','availability','theater','none',false,'Tím 4: Supabase pohľad theatre_availability_latest'),
    ('team_4/rest_theatre/tickets_sold','team_4','rest_theatre','tickets_sold','theater','unknown',false,'Tím 4: Supabase pohľad tickets_sold (pôvod neznámy)'),
    ('team_5/webhook','team_5','webhook',NULL,'theater','simulated',false,'Tím 5: push predajov vstupeniek (ich generátor)'),
    ('team_7/rest/ticket_snapshots','team_7','rest','ticket_snapshots','theater','simulated',false,'Tím 7: db2.ticket_snapshots, is_sold = random() < 0.9')
) v(source_code, team, channel, provider, domain, sales_origin, is_own, description)
UNION ALL   -- naše zdroje leteniek, ktoré nie sú v zozname vyššie
SELECT DISTINCT 'tuke-krakow/core/' || source, 'tuke-krakow', 'core', source, 'flights', 'none', true, NULL
  FROM core.flight_offer
 WHERE source NOT IN ('travelpayouts', 'ryanair')
UNION ALL   -- poskytovatelia leteniek z lake (scrapery tímu 5, tabuľky tímu 7)
SELECT DISTINCT source_code, team, channel, provider, 'flights',
       CASE team WHEN 'team_5' THEN 'simulated' WHEN 'team_7' THEN 'simulated' ELSE 'none' END,
       false, NULL
  FROM _stg_flight
 WHERE source_code NOT IN ('team_4/rest_flights')
UNION ALL   -- kanály lake (úroveň správy pre fact_lake_message)
SELECT DISTINCT m.team || '/' || m.channel, m.team, m.channel, NULL,
       CASE WHEN m.channel IN ('s3', 'sse', 'rest_flights') THEN 'flights'
            WHEN m.channel IN ('rest', 'rest_theatre', 'webhook') THEN 'theater' ELSE 'mixed' END,
       'none', m.team = 'tuke-krakow', 'Kanál data lake (úroveň správy)'
  FROM lake.message m, _wm w
 WHERE w.target = 'lake_message' AND m.id > w.lo AND m.id <= w.hi
   AND m.team || '/' || m.channel NOT IN ('team_4/rest_flights', 'team_5/webhook')
ON CONFLICT (source_code) DO UPDATE
   SET team = EXCLUDED.team, channel = EXCLUDED.channel, provider = EXCLUDED.provider,
       domain = EXCLUDED.domain, sales_origin = EXCLUDED.sales_origin, is_own = EXCLUDED.is_own,
       description = coalesce(EXCLUDED.description, dim_source.description);

-- 4e. Ponuky leteniek (SCD1: stav, miesta a časy sa prepisujú aktuálnou hodnotou).
INSERT INTO dwh.dim_flight_offer (offer_id, source_key, route_key, airline_key, flight_number,
                                  departure_at, departure_date_key, departure_time_key, arrival_at,
                                  stops, seats_total, current_status, first_seen_at, last_seen_at)
SELECT f.offer_id,
       coalesce(s.source_key, -1),
       coalesce(r.route_key, -1),
       coalesce(a.airline_key, -1),
       nullif(regexp_replace(upper(btrim(f.flight_number)), '\s+', '', 'g'), ''),
       f.departure_at,
       dwh.date_key(f.departure_at, coalesce(ao.timezone, 'Europe/Warsaw')),   -- miestny dátum odletu
       dwh.time_key(f.departure_at, coalesce(ao.timezone, 'Europe/Warsaw')),
       f.arrival_at, f.stops, f.seats_total, f.status, f.first_seen_at, f.last_seen_at
  FROM core.flight_offer f
  LEFT JOIN dwh.dim_source  s  ON s.source_code = 'tuke-krakow/core/' || f.source
  LEFT JOIN dwh.dim_route   r  ON r.route_code = upper(f.origin_iata) || '-' || upper(f.destination_iata)
  LEFT JOIN dwh.dim_airline a  ON a.airline_code = upper(btrim(f.airline_iata))
  LEFT JOIN dwh.dim_airport ao ON ao.iata = upper(f.origin_iata)
ON CONFLICT (offer_id) DO UPDATE
   SET flight_number = EXCLUDED.flight_number, arrival_at = EXCLUDED.arrival_at,
       stops = EXCLUDED.stops, seats_total = EXCLUDED.seats_total,
       current_status = EXCLUDED.current_status, last_seen_at = EXCLUDED.last_seen_at;

-- 4f. Divadlá tímu 7 (podľa názvu sály/venue).
INSERT INTO dwh.dim_theater (theater_code, theater_name, city, country, timezone, team)
SELECT DISTINCT ON (theater_code) theater_code, initcap(coalesce(venue, 'Neznáme')), 'Rím', 'Taliansko', 'Europe/Rome', 'team_7'
  FROM _stg_theater
 WHERE team = 'team_7'
 ORDER BY theater_code
ON CONFLICT (theater_code) DO UPDATE SET city = EXCLUDED.city, country = EXCLUDED.country;

-- 4g. Predstavenia: naše (core) a cudzie (lake).
INSERT INTO dwh.dim_performance (performance_nk, theater_key, title, stage, starts_at,
                                 starts_date_key, starts_time_key, status, url)
SELECT 'tuke-krakow:' || p.performance_id, t.theater_key, btrim(p.title), p.stage, p.starts_at,
       dwh.date_key(p.starts_at), dwh.time_key(p.starts_at), p.status, p.url
  FROM core.theater_performance p
  JOIN dwh.dim_theater t ON t.theater_code = 'slowacki-krakow'
ON CONFLICT (performance_nk) DO UPDATE
   SET title = EXCLUDED.title, stage = EXCLUDED.stage, starts_at = EXCLUDED.starts_at,
       starts_date_key = EXCLUDED.starts_date_key, starts_time_key = EXCLUDED.starts_time_key,
       status = EXCLUDED.status, url = coalesce(EXCLUDED.url, dim_performance.url);

INSERT INTO dwh.dim_performance (performance_nk, theater_key, title, starts_at,
                                 starts_date_key, starts_time_key, status)
SELECT DISTINCT ON (s.performance_nk)
       s.performance_nk, coalesce(t.theater_key, -1), coalesce(s.title, '(bez názvu)'), s.starts_at,
       dwh.date_key(s.starts_at, s.theater_tz), dwh.time_key(s.starts_at, s.theater_tz), s.status
  FROM _stg_theater s
  LEFT JOIN dwh.dim_theater t ON t.theater_code = s.theater_code
 ORDER BY s.performance_nk, s.observed_at DESC          -- najnovší stav vyhráva
ON CONFLICT (performance_nk) DO UPDATE
   SET title = EXCLUDED.title,
       starts_at = coalesce(EXCLUDED.starts_at, dim_performance.starts_at),
       starts_date_key = coalesce(EXCLUDED.starts_date_key, dim_performance.starts_date_key),
       starts_time_key = coalesce(EXCLUDED.starts_time_key, dim_performance.starts_time_key),
       status = coalesce(EXCLUDED.status, dim_performance.status);

-- 4h. Cenové kategórie.
INSERT INTO dwh.dim_seat_category (category_name)
SELECT DISTINCT btrim(c)
  FROM (SELECT category c FROM core.theater_snapshot
        UNION SELECT category FROM core.theater_sale
        UNION SELECT category FROM _stg_theater) x
 WHERE nullif(btrim(c), '') IS NOT NULL
ON CONFLICT (category_name) DO NOTHING;

-- 4i. Typy udalostí streamu ('flight.offer.price_changed' -> flight / offer / price_changed).
INSERT INTO dwh.dim_event_type (event_type, topic, domain, entity, action)
SELECT DISTINCT ON (event_type) event_type, topic,
       split_part(event_type, '.', 1), split_part(event_type, '.', 2),
       coalesce(nullif(split_part(event_type, '.', 3), ''), split_part(event_type, '.', 2))
  FROM core.event_log
 ORDER BY event_type, occurred_at DESC
ON CONFLICT (event_type) DO UPDATE SET topic = EXCLUDED.topic;

-- -------------------------------------------------------------------------------------
-- 5. Fakty z core (naše dáta)
-- -------------------------------------------------------------------------------------

-- A: ceny ponúk. cause='scrape' = cena zo zdroja, cause='generator' = cena s prirážkou.
INSERT INTO dwh.fact_flight_price (history_id, offer_key, route_key, airline_key, source_key,
                                   observed_date_key, observed_time_key, departure_date_key, observed_at,
                                   days_to_departure, price_kind, price, currency, price_eur,
                                   seats_left, seats_total, load_factor, status)
SELECT h.id, o.offer_key, o.route_key, o.airline_key,
       CASE WHEN h.cause = 'generator' THEN coalesce(g.source_key, o.source_key) ELSE o.source_key END,
       dwh.date_key(h.observed_at), dwh.time_key(h.observed_at), o.departure_date_key, h.observed_at,
       (dd.full_date - (h.observed_at AT TIME ZONE 'Europe/Warsaw')::date),
       CASE h.cause WHEN 'generator' THEN 'selling' ELSE 'source' END,
       h.price, f.currency,
       dwh.to_eur(h.price, f.currency, (h.observed_at AT TIME ZONE 'Europe/Warsaw')::date),
       h.seats_left, f.seats_total,
       CASE WHEN f.seats_total > 0 AND h.seats_left IS NOT NULL
            THEN round(1 - h.seats_left::numeric / f.seats_total, 4) END,
       h.status
  FROM core.flight_offer_history h
  JOIN core.flight_offer f        ON f.offer_id = h.offer_id
  JOIN dwh.dim_flight_offer o     ON o.offer_id = h.offer_id
  JOIN dwh.dim_date dd            ON dd.date_key = o.departure_date_key
  LEFT JOIN dwh.dim_source g      ON g.source_code = 'tuke-krakow/generator/flights'
ON CONFLICT (history_id) DO NOTHING;

-- B: predaje leteniek (všetky z generátora).
INSERT INTO dwh.fact_flight_sale (sale_id, offer_key, route_key, airline_key, source_key,
                                  sold_date_key, sold_time_key, departure_date_key, sold_at,
                                  days_before_departure, quantity, unit_price, total_price, currency,
                                  total_price_eur)
SELECT t.sale_id, o.offer_key, o.route_key, o.airline_key, coalesce(g.source_key, -1),
       dwh.date_key(t.sold_at), dwh.time_key(t.sold_at), o.departure_date_key, t.sold_at,
       (dd.full_date - (t.sold_at AT TIME ZONE 'Europe/Warsaw')::date),
       t.quantity, t.unit_price, t.total_price, t.currency,
       dwh.to_eur(t.total_price, t.currency, (t.sold_at AT TIME ZONE 'Europe/Warsaw')::date)
  FROM core.ticket_sale t
  JOIN dwh.dim_flight_offer o ON o.offer_id = t.offer_id
  JOIN dwh.dim_date dd        ON dd.date_key = o.departure_date_key
  LEFT JOIN dwh.dim_source g  ON g.source_code = 'tuke-krakow/generator/flights'
ON CONFLICT (sale_id) DO NOTHING;

-- C: snímky dostupnosti Teatru Słowackiego (PLN + EUR podľa ECB v deň snímky).
INSERT INTO dwh.fact_theater_availability (snapshot_id, performance_key, theater_key, category_key, source_key,
                                           observed_date_key, observed_time_key, performance_date_key,
                                           observed_at, days_to_performance, seats_available,
                                           price, currency, price_eur)
SELECT s.id, p.performance_key, p.theater_key, coalesce(c.category_key, -1), coalesce(src.source_key, -1),
       dwh.date_key(s.observed_at), dwh.time_key(s.observed_at), p.starts_date_key, s.observed_at,
       (p.starts_at AT TIME ZONE 'Europe/Warsaw')::date - (s.observed_at AT TIME ZONE 'Europe/Warsaw')::date,
       s.seats_available, s.price, s.currency,
       coalesce(s.price_eur, dwh.to_eur(s.price, s.currency, (s.observed_at AT TIME ZONE 'Europe/Warsaw')::date))
  FROM core.theater_snapshot s
  JOIN dwh.dim_performance p        ON p.performance_nk = 'tuke-krakow:' || s.performance_id
  LEFT JOIN dwh.dim_seat_category c ON c.category_name = btrim(s.category)
  LEFT JOIN dwh.dim_source src      ON src.source_code = 'tuke-krakow/core/slowacki'
ON CONFLICT (snapshot_id) DO NOTHING;

-- D: predaje vstupeniek (observed = reálne zo snímok, generator = simulované).
INSERT INTO dwh.fact_theater_sale (sale_id, performance_key, theater_key, category_key, source_key,
                                   detected_date_key, detected_time_key, performance_date_key,
                                   detected_from, detected_to, days_before_performance, quantity, is_return,
                                   unit_price, currency, unit_price_eur, revenue_eur)
SELECT t.sale_id, p.performance_key, p.theater_key, coalesce(c.category_key, -1), coalesce(src.source_key, -1),
       dwh.date_key(t.detected_to), dwh.time_key(t.detected_to), p.starts_date_key,
       t.detected_from, t.detected_to,
       (p.starts_at AT TIME ZONE 'Europe/Warsaw')::date - (t.detected_to AT TIME ZONE 'Europe/Warsaw')::date,
       t.quantity, t.quantity < 0, t.unit_price, t.currency, eur.v, round(t.quantity * eur.v, 2)
  FROM core.theater_sale t
  JOIN dwh.dim_performance p        ON p.performance_nk = 'tuke-krakow:' || t.performance_id
  LEFT JOIN dwh.dim_seat_category c ON c.category_name = btrim(t.category)
  LEFT JOIN dwh.dim_source src      ON src.source_code = CASE t.source WHEN 'generator'
                                                              THEN 'tuke-krakow/generator/theater'
                                                              ELSE 'tuke-krakow/core/slowacki' END
 CROSS JOIN LATERAL (SELECT coalesce(t.unit_price_eur,
                     dwh.to_eur(t.unit_price, t.currency, (t.detected_to AT TIME ZONE 'Europe/Warsaw')::date)) AS v) eur
ON CONFLICT (sale_id) DO NOTHING;

-- G: udalosti streamu (oneskorenie publikovania do Kafky).
INSERT INTO dwh.fact_stream_event (event_id, event_type_key, occurred_date_key, occurred_time_key, seq,
                                   occurred_at, is_published, publish_lag_s)
SELECT e.event_id, et.event_type_key, dwh.date_key(e.occurred_at), dwh.time_key(e.occurred_at), e.seq,
       e.occurred_at, e.published_at IS NOT NULL,
       round(extract(epoch FROM (e.published_at - e.occurred_at))::numeric, 3)
  FROM core.event_log e
  JOIN dwh.dim_event_type et ON et.event_type = e.event_type
ON CONFLICT (event_id) DO UPDATE      -- udalosť sa mohla medzičasom publikovať
   SET is_published = EXCLUDED.is_published, publish_lag_s = EXCLUDED.publish_lag_s
 WHERE fact_stream_event.is_published IS DISTINCT FROM EXCLUDED.is_published;

-- -------------------------------------------------------------------------------------
-- 6. Fakty z lake (iné tímy). DISTINCT ON vyberie prvý výskyt záznamu (najnižšie id správy).
-- -------------------------------------------------------------------------------------

-- E: letenky iných tímov.
INSERT INTO dwh.fact_market_flight_obs (obs_hash, lake_message_id, source_key, route_key, airline_key,
                                        observed_date_key, observed_time_key, departure_date_key,
                                        observed_at, departure_at, days_to_departure, flight_number,
                                        price, currency, price_eur, seats_available, tickets_sold,
                                        is_sold, is_direct)
SELECT DISTINCT ON (s.obs_hash)
       s.obs_hash, s.msg_id, coalesce(src.source_key, -1), coalesce(r.route_key, -1), s.airline_key,
       dwh.date_key(s.observed_at), dwh.time_key(s.observed_at),
       dwh.date_key(dep.ts, coalesce(ao.timezone, 'UTC')),
       s.observed_at, dep.ts,
       (dep.ts AT TIME ZONE coalesce(ao.timezone, 'UTC'))::date - (s.observed_at AT TIME ZONE 'Europe/Warsaw')::date,
       s.flight_number, s.price, s.currency,
       dwh.to_eur(s.price, s.currency, (s.observed_at AT TIME ZONE 'Europe/Warsaw')::date),
       s.seats_available, s.tickets_sold, s.is_sold, s.is_direct
  FROM _stg_flight s
  LEFT JOIN dwh.dim_source src  ON src.source_code = s.source_code
  LEFT JOIN dwh.dim_route r     ON r.route_code = s.origin || '-' || s.destination
  LEFT JOIN dwh.dim_airport ao  ON ao.iata = s.origin
 CROSS JOIN LATERAL (SELECT dwh.try_ts(s.dep_txt, coalesce(ao.timezone, 'UTC')) AS ts) dep
 WHERE (s.price IS NULL OR s.price >= 0)                    -- záporná cena = chybný záznam
   AND (dep.ts IS NULL OR dep.ts BETWEEN '2024-01-01' AND '2029-12-31')  -- mimo rozsahu dim_date
 ORDER BY s.obs_hash, s.msg_id
ON CONFLICT (obs_hash) DO NOTHING;

-- F: divadlá iných tímov.
INSERT INTO dwh.fact_market_theater_obs (obs_hash, lake_message_id, source_key, theater_key, performance_key,
                                         category_key, observed_date_key, observed_time_key,
                                         performance_date_key, observed_at, seats_available, price,
                                         currency, price_eur, tickets_sold, is_sold)
SELECT DISTINCT ON (s.obs_hash)
       s.obs_hash, s.msg_id, coalesce(src.source_key, -1), coalesce(p.theater_key, -1),
       coalesce(p.performance_key, -1), coalesce(c.category_key, -1),
       dwh.date_key(s.observed_at), dwh.time_key(s.observed_at), p.starts_date_key, s.observed_at,
       s.seats_available, s.price, s.currency,
       dwh.to_eur(s.price, s.currency, (s.observed_at AT TIME ZONE 'Europe/Warsaw')::date),
       s.tickets_sold, s.is_sold
  FROM _stg_theater s
  LEFT JOIN dwh.dim_source src      ON src.source_code = s.source_code
  LEFT JOIN dwh.dim_performance p   ON p.performance_nk = s.performance_nk
  LEFT JOIN dwh.dim_seat_category c ON c.category_name = s.category
 ORDER BY s.obs_hash, s.msg_id
ON CONFLICT (obs_hash) DO NOTHING;

-- H: všetky správy data lake (objem príjmu podľa tímu a kanála, vrátane našich).
INSERT INTO dwh.fact_lake_message (lake_message_id, source_key, received_date_key, received_time_key,
                                   received_at, payload_bytes, is_json, item_count)
SELECT m.id, coalesce(src.source_key, -1), dwh.date_key(m.received_at), dwh.time_key(m.received_at),
       m.received_at, octet_length(m.payload_raw), m.payload_json IS NOT NULL,
       CASE WHEN jsonb_typeof(m.payload_json) = 'array' THEN jsonb_array_length(m.payload_json)
            WHEN jsonb_typeof(m.payload_json->'rows') = 'array' THEN jsonb_array_length(m.payload_json->'rows')
            WHEN jsonb_typeof(m.payload_json->'data') = 'array' THEN jsonb_array_length(m.payload_json->'data')
            WHEN jsonb_typeof(m.payload_json->'flights') = 'array' THEN jsonb_array_length(m.payload_json->'flights')
            ELSE 1 END
  FROM lake.message m
  JOIN _wm w ON w.target = 'lake_message'
  LEFT JOIN dwh.dim_source src ON src.source_code = m.team || '/' || m.channel
 WHERE m.id > w.lo AND m.id <= w.hi
ON CONFLICT (lake_message_id) DO NOTHING;

-- -------------------------------------------------------------------------------------
-- 7. Vodoznaky, protokol behu a štatistiky pre plánovač dopytov
-- -------------------------------------------------------------------------------------
UPDATE dwh.etl_watermark e
   SET last_id = greatest(e.last_id, w.hi), updated_at = now()
  FROM _wm w
 WHERE w.target = e.target;

INSERT INTO dwh.etl_run (started_at, row_counts)
SELECT r.started_at, jsonb_build_object(
    'dim_airport',               (SELECT count(*) FROM dwh.dim_airport),
    'dim_airline',               (SELECT count(*) FROM dwh.dim_airline),
    'dim_route',                 (SELECT count(*) FROM dwh.dim_route),
    'dim_source',                (SELECT count(*) FROM dwh.dim_source),
    'dim_flight_offer',          (SELECT count(*) FROM dwh.dim_flight_offer),
    'dim_theater',               (SELECT count(*) FROM dwh.dim_theater),
    'dim_performance',           (SELECT count(*) FROM dwh.dim_performance),
    'dim_seat_category',         (SELECT count(*) FROM dwh.dim_seat_category),
    'dim_event_type',            (SELECT count(*) FROM dwh.dim_event_type),
    'fact_flight_price',         (SELECT count(*) FROM dwh.fact_flight_price),
    'fact_flight_sale',          (SELECT count(*) FROM dwh.fact_flight_sale),
    'fact_theater_availability', (SELECT count(*) FROM dwh.fact_theater_availability),
    'fact_theater_sale',         (SELECT count(*) FROM dwh.fact_theater_sale),
    'fact_market_flight_obs',    (SELECT count(*) FROM dwh.fact_market_flight_obs),
    'fact_market_theater_obs',   (SELECT count(*) FROM dwh.fact_market_theater_obs),
    'fact_stream_event',         (SELECT count(*) FROM dwh.fact_stream_event),
    'fact_lake_message',         (SELECT count(*) FROM dwh.fact_lake_message),
    'stg_lake_flight_rows',      (SELECT count(*) FROM _stg_flight),
    'stg_lake_theater_rows',     (SELECT count(*) FROM _stg_theater))
  FROM _run r;

COMMIT;

-- Štatistiky aj pre dimenzie: bez nich plánovač odhaduje napr. 340 trás namiesto 5
-- a volí horší plán (zistené v 04_explain.sql).
VACUUM (ANALYZE) dwh.fact_flight_price;   -- VACUUM obnoví visibility map pre Index Only Scan
ANALYZE dwh.fact_flight_sale, dwh.fact_theater_availability, dwh.fact_theater_sale,
        dwh.fact_market_flight_obs, dwh.fact_market_theater_obs, dwh.fact_stream_event,
        dwh.fact_lake_message, dwh.dim_date, dwh.dim_time, dwh.dim_airport, dwh.dim_airline,
        dwh.dim_route, dwh.dim_source, dwh.dim_flight_offer, dwh.dim_theater,
        dwh.dim_performance, dwh.dim_seat_category, dwh.dim_event_type;

-- Výsledok behu
SELECT run_id, finished_at - started_at AS trvanie, jsonb_pretty(row_counts) AS pocty
  FROM dwh.etl_run ORDER BY run_id DESC LIMIT 1;
