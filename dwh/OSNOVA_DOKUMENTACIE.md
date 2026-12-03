# Osnova technickej dokumentácie

Cieľový rozsah: približne 150 strán vrátane obrázkov, schém, informačného balíčka a príloh s kódom.
Pri každej kapitole je orientačný počet strán, čo do nej patrí, z ktorých súborov repozitára sa dá čerpať
a ktoré obrázky (O), tabuľky (T) a snímky obrazovky (S) treba pripraviť. Grafy `g01`–`g11` vytvorí
`dwh/05_grafy.py` do `dwh/grafy/`.

| Časť | Strán |
|---|---|
| Úvodné časti | 8 |
| Kapitoly 1–11 | 102 |
| Literatúra | 2 |
| Prílohy A–I | 38 |
| **Spolu** | **≈ 150** |

---

## Úvodné časti (8 s.)

- Titulná strana (TUKE, FEI, predmet Dátové inžinierstvo, tím, mená, akademický rok)
- Abstrakt v slovenčine a angličtine, kľúčové slová (5–8)
- Obsah
- Zoznam obrázkov, zoznam tabuliek
- Zoznam skratiek (API, CDC, DWH, ECB, ETL, IATA, JSON, KRK, OLAP, PLN, REST, SASL, SCD, SSE, ...)

## 1 Úvod (4 s.)

1.1 Cieľ projektu a motivácia
1.2 Zadanie a jeho výklad (domény letenky a divadlo, mesto Kraków, Teatr Słowackiego)
1.3 Rozsah a obmedzenia (simulované predaje, žiadna koordinácia medzi tímami)
1.4 Štruktúra dokumentu

*Zdroje:* `docs/ZADANIE.md`, `SUHRN_PROJEKTU.md`

## 2 Analýza domény a zdrojov dát (14 s.)

2.1 Doména letenky: lety jedným smerom do KRK, výber 16 trás, horizont 90 dní
2.2 Zdroj 1: Travelpayouts (Aviasales Data API): obsah, limity, token, cache ceny
2.3 Zdroj 2: Ryanair Fare Finder; prečo nie Wizz Air (ochrana „či ste človek“)
2.4 Doména divadlo: Teatr Słowackiego, program, pokladňa, mapa miest, ceny v PLN
2.5 Prepočet na EUR podľa kurzu ECB
2.6 Funkčné a nefunkčné požiadavky (tabuľka)

*Zdroje:* `docs/zdroje/*.md`, `config/routes.yaml`, `config/routes_ryanair.yaml`
*O:* mapa letísk s trasami do KRK · *T:* zoznam trás, porovnanie zdrojov, požiadavky · *S:* ukážka odpovede API

## 3 Architektúra systému (14 s.)

3.1 Celkový tok dát: zdroje → zberače → PostgreSQL (raw, core) → publisher → Kafka → tímy / API / data lake → DWH
3.2 Komponenty a frekvencie behu (tabuľka zo `SUHRN_PROJEKTU.md`)
3.3 Voľba technológií a zdôvodnenie (Kafka namiesto fronty, PostgreSQL, Python, FastAPI)
3.4 Nasadenie: Google Cloud VM, Docker Compose, Caddy, otvorené porty, zálohy
3.5 Bezpečnosť: listenery INTERNAL/EXTERNAL, SASL_SSL + SCRAM, ACL iba na čítanie

*Zdroje:* `docs/ARCHITEKTURA.md`, `docs/NASADENIE.md`, `docker-compose.prod.yml`, `deploy/`
*O:* diagram architektúry, diagram nasadenia (kontajnery) · *S:* `docker compose ps`, Kafka UI

## 4 Zber dát a generátory (14 s.)

4.1 Spoločný návrh zberača (`collectors/base.py`), ukladanie surových odpovedí (`raw.fetch_log`)
4.2 Zberač Travelpayouts, zberač Ryanair, identita ponuky (`offer_id`)
4.3 Zberač divadla: program, snímky dostupnosti, odvodenie predaja z rozdielu snímok
4.4 Generátor predaja leteniek: model obsadenosti, prirážka `price_markup` (väzba na graf `g03`)
4.5 Generátor predaja vstupeniek, označenie `source = generator`
4.6 Schéma `core` (ER diagram tabuliek, migrácie Alembic 0001–0005)

*Zdroje:* `src/krakow_di/collectors/`, `generator/`, `repo/`, `migrations/versions/`
*O:* ER diagram `core`, stavový diagram ponuky (active → sold_out/expired) · *T:* tabuľky `core.*`

## 5 Streaming a rozhrania pre iné tímy (12 s.)

5.1 Model udalostí: typy, obálka (envelope), verzovanie, JSON Schema
5.2 Publisher a `core.event_log` (poistka pri výpadku Kafky, `published_at`)
5.3 Kafka: topiky, kľúče správ, retencia, partície
5.4 Brána: REST, SSE (`Last-Event-ID`), WebSocket; webhook pre tím 5
5.5 Overenie z vonkajšej siete (`tools/check_external.py`, 4/4 kontroly)
5.6 Zdravie streamu: oneskorenie publikovania (Q6a) a graf udalostí v čase (`g10`)

*Zdroje:* `docs/UDALOSTI.md`, `docs/asyncapi.yaml`, `schemas/events/`, `src/krakow_di/api/`, `docs/PRIPOJENIE.md`
*O:* `g10`, sekvenčný diagram zberač → publisher → Kafka → konzument · *T:* topiky, typy udalostí, Q6a · *S:* `/docs` (OpenAPI), SSE v `curl`

## 6 Data lake (12 s.)

6.1 Princíp: surové dáta bez normalizácie (`lake.message`), `source_ref`, deduplikácia
6.2 Univerzálne adaptéry (kafka, sse, ws, rest) a vlastné adaptéry tímov
6.3 Tím 4 (Supabase REST + FastAPI), tím 5 (S3/R2 + webhook), tím 7 (SSE + REST)
6.4 Objem a kvalita príjmu (Q6b, graf `g09`), výpadky zdrojov (tím 7 SSE do 13. 11.)
6.5 Zistenia o dátach iných tímov (simulované `is_sold`, `tickets_sold`, formáty časov)

*Zdroje:* `docs/timy/*.md`, `config/lake_sources.yaml`, `src/krakow_di/lake/`, `tools/lake_prehlad.sql`
*O:* `g09`, schéma adaptérov · *T:* porovnanie rozhraní tímov, Q6b

## 7 Dátový sklad (20 s.)

7.1 Požiadavky na DWH a analytické otázky
7.2 Návrh modelu: súhvezdie faktov, zrno každého faktu (tabuľka 8 faktov)
7.3 Dimenzie a hierarchie (dátum, čas, geografia, zdroj, divadlo); SCD typ 1; neznáme členy (−1)
7.4 Fyzický návrh: kľúče, cudzie kľúče, indexy (B-tree, BRIN, krycí čiastočný index)
7.5 ETL proces: staging z lake, čistenie (bezpečné prevody, časové pásma letísk, IATA, meny, kódovanie
    UTF-8), deduplikácia `obs_hash`, idempotencia (ON CONFLICT), inkrementálny vodoznak, protokol `etl_run`
7.6 Beh ETL: objemy a časy (prvý beh 47 min; 7,97 mil. → 7,85 mil. riadkov), následné inkrementálne behy
7.7 Kvalita dát (Q7a–c): letiská bez súradníc, odľahlé ceny tímu 5, podiel neznámych členov

*Zdroje:* `dwh/01_dwh_schema.sql`, `dwh/02_etl_load.sql`, `dwh/ANALYTIKA.md` (1.1)
*O:* ER diagram schémy `dwh` (vygenerovať v DBeaver/pgAdmin), diagram toku ETL · *T:* fakty a zrno, dimenzie, pravidlá čistenia, počty riadkov · *S:* výstup `dwh.etl_run`

## 8 Analýza dát a OLAP (18 s.)

8.1 Kedy kúpiť letenku do Krakowa? (Q1, grafy `g01`, `g02`)
8.2 Dynamické oceňovanie generátora (Q2, `g03`)
8.3 Vypredávanie divadla a reálny vs. simulovaný predaj (Q3a/b, `g04`, `g05`)
8.4 Prílety vs. divadlo: korelácia cez spoločnú dimenziu dátumu (Q4)
8.5 Kraków v porovnaní s mestami iných tímov (Q5, `g06`)
8.6 Roll-up a drill-down: teória, R1 (dátum), R2 (geografia, `g08`), R3 (GROUPING SETS)
8.7 Drill-down do anomálie 20. 11. (R1-drill a–c, `g07`)

*Zdroje:* `dwh/03_analytika.sql`, `dwh/ANALYTIKA.md`, výstup `analitika_vystup.txt`
*O:* `g01`–`g08` · *T:* výsledky Q1–Q5, R1–R3 (skrátené)

## 9 Výkon a optimalizácia dopytov (8 s.)

9.1 Metodika merania (EXPLAIN ANALYZE, BUFFERS, studená vs. teplá cache)
9.2 Rozbor plánu A, identifikované problémy
9.3 Optimalizácie (agregácia pred spojením, krycí čiastočný index, štatistiky, `work_mem`)
9.4 Plán B a porovnanie (graf `g11`), záver a ďalšie kroky (materializované pohľady, particionovanie)

*Zdroje:* `dwh/04_explain.sql`, `dwh/ANALYTIKA.md` (časť 3), `explain_vystup.txt`
*O:* `g11`, vizualizácia plánu (explain.dalibo.com) · *T:* porovnanie metrík · *S:* plán A a B

## 10 Testovanie a prevádzka (6 s.)

10.1 Automatické testy (pytest: zberače, generátor, lake adaptéry, kontrakt udalostí)
10.2 Overenie streamu z vonkajšej siete, kontrola dátového reťazca (počty udalostí = správy v lake)
10.3 Zálohovanie, monitoring (`/health`, `/api/v1/stats`), obnova po výpadku

*Zdroje:* `tests/`, `tools/check_external.py`, `deploy/backup.sh` · *T:* prehľad testov · *S:* výstup `pytest`

## 11 Zhodnotenie (4 s.)

11.1 Splnenie požiadaviek zadania (tabuľka požiadavka → riešenie → stav)
11.2 Hlavné zistenia z dát (3–5 viet zo `ANALYTIKA.md` 1.1)
11.3 Obmedzenia (simulované predaje leteniek, kvalita dát tímu 5, výpadky zdrojov)
11.4 Možné rozšírenia (váha dňa v týždni v generátore, SCD typ 2, materializované agregácie, BI nástroj)

## Zoznam literatúry (2 s.)

Dokumentácia PostgreSQL (EXPLAIN, GROUPING SETS, indexy), Apache Kafka, Kimball: *The Data Warehouse Toolkit*,
API dokumentácia zdrojov (Travelpayouts, Ryanair), ECB kurzy, JSON Schema.

---

## Prílohy (38 s.)

**A Informačný balíček (8 s.)**: samostatne použiteľný popis toho, čo poskytujeme iným tímom:
zoznam topikov a typov udalostí, formát obálky, príklady správ (každý typ), prístupové údaje a spôsoby
pripojenia (Kafka SASL_SSL, SSE, WebSocket, REST), retencia, frekvencie, význam polí (`simulated`,
`source`, meny), kontakty. *Zdroje:* `docs/PRE_TIMY.md`, `docs/PRIPOJENIE.md`, `docs/UDALOSTI.md`,
`docs/asyncapi.yaml`, štatistiky z `tools/lake_prehlad.sql`.

**B JSON schémy udalostí (4 s.)**: `schemas/events/*.json` (vybrané celé, ostatné skrátené)

**C SQL skripty dátového skladu (12 s.)**: `dwh/01_dwh_schema.sql`, `dwh/02_etl_load.sql`
(celé, menším písmom), `dwh/03_analytika.sql` (výber)

**D Skript grafov (3 s.)**: `dwh/05_grafy.py`

**E Výstupy analytických dopytov (3 s.)**: `analitika_vystup.txt` (skrátené)

**F Plány vykonania (2 s.)**: `explain_vystup.txt`

**G Konfigurácia (3 s.)**: `docker-compose.prod.yml`, `config/lake_sources.yaml` (bez tajomstiev)

**H Návod na spustenie (2 s.)**: inštalácia, `.env`, migrácie, spustenie, ETL a grafy

**I Snímky obrazovky (1 s. + podľa potreby)**: Kafka UI, OpenAPI `/docs`, DBeaver ER diagram, výstupy

## Kontrolný zoznam pred odovzdaním

- [ ] všetky čísla v kapitolách 7–9 zodpovedajú poslednému behu ETL a `analitika_vystup.txt`
- [ ] výstupy sú bez poškodenej diakritiky (spúšťať `psql -f ... -o ...`, skripty majú `\encoding UTF8`)
- [ ] v pláne B je druhý (teplý) beh, nie prvý
- [ ] každý obrázok a tabuľka má číslo, popis a odkaz v texte
- [ ] simulované dáta sú v texte aj grafoch vždy označené ako simulované
- [ ] prílohy neobsahujú heslá, tokeny ani kľúče (`.env`)
