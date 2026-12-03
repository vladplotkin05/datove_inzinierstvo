# Analytika nad dátovým skladom

Podklad pre kapitoly technickej dokumentácie „Analytické dopyty“, „OLAP operácie roll-up a drill-down“
a „Analýza plánu vykonania“. Dopyty sú v [`03_analytika.sql`](03_analytika.sql), plán vykonania v
[`04_explain.sql`](04_explain.sql).

> **Dôležité pre interpretáciu:** predaj leteniek je vždy simulovaný naším generátorom, `is_sold` tímu 7
> je náhodný (`random() < 0.9`) a `tickets_sold` tímu 5 je ich simulácia. Reálne sú iba ceny leteniek,
> program a dostupnosť miest v divadle a predaje vstupeniek zistené z rozdielu snímok
> (`dim_source.sales_origin = 'real'`). Dopyty preto vždy uvádzajú, z akých dát vychádzajú.

## 1. Analytické dopyty (storytelling)

Dopyty tvoria jeden príbeh: *Ako sa správajú ceny a dopyt okolo Krakowa a čo z toho vieme vyčítať
o letenkách, divadle a o našom dátovom toku?*

| Dopyt | Biznis otázka | Fakty a dimenzie | Ako čítať výsledok |
|---|---|---|---|
| **Q1** | Kedy kúpiť letenku do Krakowa? | `fact_flight_price` (iba `price_kind = 'source'`), `dim_route`, `dim_airport` | Priemer a medián ceny v pásmach predstihu (60+, 30–59, 14–29, 7–13, 0–6 dní). Stĺpec `zmena_pct_vs_najskorsie` ukazuje, o koľko % je nákup drahší (+) alebo lacnejší (−) než najskorší nákup na tej istej trase. Ceny sú reálne zo zdrojov Travelpayouts a Ryanair. |
| **Q2** | Ako generátor dvíha ceny podľa obsadenosti? | `fact_flight_price` (`selling` vs. posledná `source` tej istej ponuky) | Prirážka = predajná cena / cena zo zdroja v pásmach obsadenosti 0–100 %. Riadok `SPOLU` obsahuje Pearsonov koeficient `corr(obsadenosť, prirážka)`. Overuje, či dynamické oceňovanie generátora funguje podľa návrhu. |
| **Q3a** | Ako rýchlo sa vypredáva Teatr Słowackiego? | `fact_theater_availability`, `dim_theater` | „Krivka vypredania“: priemerný podiel voľných miest oproti prvej snímke podľa počtu dní do predstavenia. Reálne dáta. |
| **Q3b** | Kopíruje simulovaný predaj reálny vzor? | `fact_theater_sale`, `dim_source`, `dim_date` (deň predstavenia) | Reálne vs. simulované kusy a tržby podľa dňa v týždni, vrátené vstupenky a podiel dňa na reálnych predajoch. |
| **Q4** | Súvisia prílety do Krakowa s divadelnými predstaveniami? | `fact_flight_sale`, `fact_theater_sale`, `dim_date` | Denné súčty predaných leteniek (podľa dňa odletu) a reálne predaných vstupeniek (podľa dňa predstavenia). Korelácia `r` a sklon regresie za všetky dni, víkendy a pracovné dni (`ROLLUP`). Je to ukážka metódy prepojenia dvoch hviezd cez spoločnú dimenziu dátumu, nie kauzálny záver. |
| **Q5** | Je Kraków lacná destinácia? | `fact_flight_price` ∪ `fact_market_flight_obs`, `dim_route.distance_km`, `dim_airline.is_low_cost` | Cena za 100 km letu pre cieľové mestá všetkých tímov (Kraków, Praha, Rím, Dublin), delené na nízkonákladové a klasické aerolinky. Ukazuje hodnotu integrácie data lake: bez dát iných tímov by porovnanie nebolo možné. |
| **Q7a–c** | Aká je kvalita dát? | `fact_market_flight_obs`, `dim_airport`, `dim_source` | Letiská bez súradníc (trasy bez vzdialenosti), rozdelenie cien podľa zdroja a meny (odľahlé hodnoty, napr. tím 5) a podiel neznámych členov dimenzií vo faktoch. |
| **Q6a/b** | Je dátový tok zdravý? | `fact_stream_event`, `fact_lake_message` | Počet udalostí, nepublikované udalosti a medián/p95 oneskorenia publikovania do Kafky. Objem a kvalita príjmu do data lake podľa tímu a kanála. |

### 1.1 Zistenia z reálnych dát

Stav: dáta do 28. 11. 2026; prvý úplný beh ETL (`dwh.etl_run` č. 1, 47 min), inkrementálne behy č. 2 a 3
(po **36 s**; beh č. 2 spracoval iba 26 008 nových riadkov leteniek a 6 534 riadkov divadla z lake). Výstupy:
`analitika_vystup.txt`, `explain_vystup.txt` (oba v UTF-8, spustené cez `psql -f ... -o ...`).

**Objem skladu po prvom behu ETL (47 min 16 s):**

| Tabuľka | Riadkov | Poznámka |
|---|---|---|
| `fact_market_flight_obs` | 7 850 736 | zo 7 968 861 riadkov stagingu (1,5 % duplicít odstránených cez `obs_hash`) |
| `fact_lake_message` | 601 057 | všetky správy data lake |
| `fact_stream_event` | 422 037 | všetky udalosti nášho streamu |
| `fact_flight_price` | 324 445 | z toho 206 202 cien zo zdroja |
| `fact_theater_availability` | 129 416 | snímky Teatru Słowackiego |
| `fact_flight_sale` | 111 181 | 177 889 predaných leteniek (simulované) |
| `fact_market_theater_obs` | 55 717 | z 835 632 riadkov stagingu: 93 % sú opakované snímky REST |
| `fact_theater_sale` | 5 344 | reálne aj simulované predaje |
| dimenzie | 4 927 ponúk, 1 776 predstavení, 384 trás, 315 letísk | |

Prvý beh spracuje celú históriu data lake (6,5 GB objektov S3 tímu 5) za 47 minút; inkrementálny beh
podľa vodoznaku trvá 36 sekúnd, teda ETL sa dá spúšťať pravidelne (napr. každú hodinu).

**Q1: Kedy kúpiť letenku do Krakowa?** Najlacnejšie je kupovať 60 a viac dní vopred. Na typickej trase
(medián zo 16 trás s dostatkom dát) je nákup v posledných 6 dňoch o **102 %** drahší, teda cena sa zhruba
zdvojnásobí. Najvyšší skok má Charleroi (+192 %), Madrid (+151 %) a Barcelona (+140 %), najnižší Oslo-Torp
(+14 %) a Štokholm (+63 %). Pásmo 14–29 dní je na viacerých trasách takmer rovnako lacné ako 60+ dní
(Bergamo +2,5 %, Luton +6,8 %, Štokholm +7,4 %, Dublin a Torp dokonca −11,7 %); zdražovanie sa láme
približne týždeň pred odletom. Najlacnejšia trasa je Bergamo (priemer 33 € pri nákupe 60+ dní vopred),
najdrahšia Madrid. Trasy BRU-KRK (30 pozorovaní) a GRO-KRK (31) majú málo dát, nie sú reprezentatívne.

**Q2: Dynamické oceňovanie generátora** funguje podľa návrhu: do 50 % obsadenosti je prirážka presne
1,000 (žiadna), potom rastie: 50–60 % → +7,6 %, 70–80 % → +11,2 %, 80–90 % → +15,4 %, 90–100 % → +23,8 %.
Korelácia obsadenosti a prirážky za všetkých 118 243 predajných cien je **r = 0,83** (silná kladná). V pásmach
do 50 % je korelácia nedefinovaná (prirážka je konštantná), preto sa uvádza iba za celok.

**Q3a: Krivka vypredania divadla.** Za 100 % sa berie najvyšší pozorovaný počet voľných miest predstavenia
a kategórie (odhad miest v predaji) a podiel sa počíta ako pomer súčtov. 30 a viac dní pred predstavením zostáva
voľných **59,4 %** miest, 15–29 dní pred 25,9 %, 8–14 dní pred 16,4 %, 4–7 dní pred 10,6 % a 1–3 dni pred 9,6 %.
V deň predstavenia podiel mierne stúpne na 14,6 %: časť miest sa tesne pred predstavením vráti do predaja.
Denný graf `g04` klesá plynulo zo ~77 % (60 dní pred) na ~10 % (posledný týždeň); väčšina vstupeniek sa teda
predá v posledných piatich týždňoch. Prvá verzia metriky (pomer k prvej snímke, priemer pomerov) bola nestabilná
a v grafe po dňoch prekračovala 100 %, lebo divadlo niekedy uvoľní ďalšie miesta až po prvej snímke.

**Q3b: Reálny vs. simulovaný predaj podľa dňa predstavenia.** Reálne sa najviac predáva na sobotu
(1 019 ks, 20,1 %), štvrtok (954 ks) a nedeľu (910 ks), najmenej na utorok (284 ks, 5,6 %). Generátor víkend
podceňuje: na sobotu a nedeľu simuluje len asi polovicu reálneho predaja (512 a 519 ks), v pracovné dni je
blízko reality. **Návrh zlepšenia generátora:** váha podľa dňa v týždni. Vrátených miest je spolu 2 617,
teda vracanie je bežný jav (uvoľnené rezervácie).

**Q4: Prílety vs. divadlo.** Korelácia denného predaja leteniek do KRK (priemer 1 210 ks/deň) a reálne
predaných vstupeniek (34 ks/deň) je **r = 0,03**, teda žiadna lineárna súvislosť. To je očakávaný výsledok:
predaj leteniek simuluje generátor nezávisle od programu divadla. Reálny údaj je, že divadlo predáva na
víkendové predstavenia o 54 % viac vstupeniek denne (45,9 vs. 29,9). Metóda prepojenia dvoch hviezd cez
`dim_date` je pripravená pre reálne dáta o predaji leteniek.

**Q5: Je Kraków lacná destinácia?** Áno. Pri priamych letoch nízkonákladových aerolinek stojí let do Krakowa
**5,06 € za 100 km** (17 trás, 202 933 pozorovaní), do Ríma 5,23 € (tím 7), do Dublinu 8,61 € (tím 4, 81 trás)
a do Prahy **9,89 €** (tím 5, 17 trás, 528 925 pozorovaní). Klasické aerolinky sú dvakrát až trikrát drahšie
(Kraków 12,66 €, Rím 11,81 €, Dublin 17,50 €, Praha 23,17 €). Pôvodná hodnota Prahy (25–61 € za 100 km) nebola
chyba meny, ale iný druh letov: 95 % záznamov tímu 5 pochádza zo scrapera `esky_fast` a sú to lety s prestupmi
(medián 331 €). Q5 a graf `g06` preto porovnávajú iba priame lety (`is_direct IS DISTINCT FROM false`), lebo naše
trasy sú iba priame. Hodnota Dublinu sa po doplnení súradníc letísk (Q7a) zmenila zo 6,47 € na 8,61 €, lebo do
porovnania vstúpilo viac jeho trás.

**Q6a: Zdravie streamu.** Všetkých 422 037 udalostí je publikovaných (0 nepublikovaných). Udalosti generátora
(`ticket.sold`, `offer.expired`, `offer.sold_out`) idú do Kafky takmer okamžite (medián 0,8 s, p95 1,3 s).
Udalosti zberačov majú medián 165 s (`offer.observed`) až 928 s (`offer.price_changed`) a p95 okolo 30 min,
lebo `occurred_at` je čas pozorovania a publisher odosiela až po dokončení celého behu zberača (dávka).
Divadlo: medián 94–98 s, p95 2 min.

**Q6b: Data lake.** 601 057 správ: tím 5 (S3) 160 038 objektov so 7,83 mil. záznamami a 6,47 GB, naše
vlastné správy z Kafky 424 070 (o 0,5 % viac ako udalostí v `event_log`; doručovanie at-least-once).
Tím 7 cez SSE posielal dáta iba do 13. 11. 2026, tím 4 do 23.–24. 11.; to sú výpadky zdrojov, nie nášho príjmu.

**R1: Tržby divadla.** Október 129 640 €, november (do 28. 11.) 100 187 €, spolu 229 827 € (vrátane
simulovaných predajov). Reálne kusy 5 064, simulované 3 738.

**R1-drill: anomália v 47. týždni.** Drill-down z mesiaca na týždne ukázal prepad 47. týždňa (405 ks oproti
920–1 240 ks v ostatných týždňoch). Ďalší krok na úroveň dňa ho vysvetlil: **20. 11. (piatok) bol čistý predaj
−281 ks a −7 947 €**, teda hromadné vrátenie miest. Konkrétne predstavenie a kategóriu ukáže R1-drill c.
V mesačnom súčte je táto udalosť neviditeľná; je to praktický príklad, prečo drill-down potrebujeme. Najsilnejší
deň mesiaca bol 10. 11. (utorok, 226 ks, 6 879 €) so špičkou medzi 13:00 a 14:00 (76 ks).

**R1-drill c: čo sa stalo 16. a 20. 11.** Oba dni sú tvorené **reálnymi** vráteniami (zo snímok), nie simuláciou.
- **20. 11.** (čistý predaj −281 ks, −7 947 €): najväčší podiel má jedno predstavenie, *Proszę Państwa, Wyspiański
  umiera* z 22. 12. (202 vrátených a 5 predaných miest v troch kategóriách, −197 ks, −4 628 €). Ďalej *Wyzwolenie*
  (predstavenia 11.–13. 12., 115 vrátených, −109 ks, −3 410 €), *Kraków narodowej sztuce, czyli tryumf miernoty*
  (25. a 26. 11., 46 vrátených, −36 ks, −1 141 €) a *Antygona* (5. 12., −11 ks). Vrátenia sa týkajú decembrových
  predstavení a hlavne kategórie „Normalny“; také veľké a naraz uvoľnené počty miest zodpovedajú zrušeniu skupinovej
  rezervácie alebo blokácie miest. Príčinu z dát pokladne nevieme potvrdiť, vidíme iba to, že miesta sa vrátili do predaja.
- **16. 11.** (kladný počet kusov +39, ale záporné tržby −94 €): reálne vrátenia drahších vstupeniek prevážili nové
  predaje lacnejších. Najväčší vplyv mali *Kraków narodowej sztuce, czyli tryumf miernoty* (25. 11., 10 predaných
  a 39 vrátených, −904 €) a *Państwo / Der Staat* (tri januárové predstavenia, 40 vrátených a 1 predané miesto, −1 303 €).

**Q7: Kvalita dát.**
- **Letiská bez súradníc (Q7a):** najviac LPL Liverpool (422 789 pozorovaní na 2 trasách); ďalej kódy miest
  namiesto letísk (LON, PAR, MIL, ROM, STO, BUH, NYC, YTO) a menej častých letísk (Kišiňov, Tbilisi, Jerevan...).
  Všetkých 20 bolo doplnených do číselníka a vzdialenosti trás sa dopočítali v behu ETL č. 3. Po doplnení zostali
  bez súradníc už iba zriedkavé letiská (najčastejšie DXB so 70 pozorovaniami).
- **Ceny podľa zdroja (Q7b):** tím 5 tvoria takmer výlučne lety s prestupmi zo scrapera `esky_fast`
  (pozri Q5). Tím 7 posiela v `flightwatch_observations` aj ceny v GBP, DKK a SEK; prepočet na EUR podľa ECB
  funguje (medián 73 €, 55 €, 77 €). Tím 4 má 5 cien nad 1 000 € (maximum 2 647 €).
- **Neznáme členy (Q7c):** v našich dátach 0 %. V dátach iných tímov chýba aerolinka v 22,6 % záznamov
  (napr. text „Objavte najlacnejšie lety“ u tímu 5 namiesto názvu) a dátum odletu v 29,5 % (časy, ktoré sa
  nedajú jednoznačne prečítať). Takéto záznamy majú kľúč −1 alebo NULL a do analýz cien podľa trasy vstupujú,
  do analýz podľa aerolinky nie.

**R2/R3: Predaj leteniek (simulovaný).** 111 181 transakcií, 177 889 leteniek, 8,99 mil. €. Najviac tržieb má
Spojené kráľovstvo (Luton + Stansted, 1,69 mil. €), potom Španielsko a Taliansko (po 1,47–1,48 mil. €).
Nízkonákladové aerolinky tvoria 97 % predaných leteniek (priemerná cena 51 €, klasické 156 €). Najdrahšia
trasa je Brusel-Zaventem (153 €, predávaná iba krátko pred odletom, priemerný predstih 6,4 dňa),
najlacnejšia Oslo-Torp (32 €).

## 2. Roll-up a drill-down

**Roll-up** (zhrnutie) je OLAP operácia, ktorá presúva agregáciu na vyššiu úroveň hierarchie dimenzie
(deň → mesiac → rok, trasa → mesto → krajina). Detail sa stráca, pribúdajú medzisúčty. **Drill-down**
(ponorenie) je opačná operácia: z vyššej úrovne prechádza na nižšiu a ukazuje, z čoho sa súčet skladá.

V SQL sa roll-up realizuje cez `GROUP BY ROLLUP (a, b, c)`. Ten vytvorí zoskupenia `(a, b, c)`,
`(a, b)`, `(a)` a `()`, teda detail, medzisúčty po úrovniach a celkový súčet. Funkcia `GROUPING(stĺpec)`
vracia 1, ak je stĺpec v danom riadku zrolovaný (riadok je medzisúčet). Používame ju na popisy
„Σ štvrťrok“, „Σ krajina“, „SPOLU“. Funkcia `GROUPING(a, b, c)` vráti bitovú masku úrovne agregácie
(0 = detail, 7 = celkový súčet).

Hierarchie v sklade:

- **čas:** `dim_date` rok → štvrťrok → mesiac → ISO týždeň → deň, potom `dim_time` časť dňa → hodina,
- **geografia:** `dim_airport` krajina → mesto → letisko, nad ním `dim_route` (trasa),
- **zdroj:** `dim_source` tím → kanál → poskytovateľ,
- **divadlo:** `dim_theater` → `dim_performance` → `dim_seat_category`.

### R1: roll-up tržieb divadla po hierarchii dátumu

`GROUP BY ROLLUP (d.year, d.quarter, d.month)` nad `fact_theater_sale`. Výsledok obsahuje riadky za
jednotlivé mesiace (úroveň 0), medzisúčet štvrťroka (úroveň 1), medzisúčet roka (úroveň 3) a celkový
súčet (úroveň 7). Pre každú úroveň vidíme reálne a simulované kusy a tržby v EUR. Roll-up tak odpovedá
na otázku „koľko divadlo zarobilo za štvrťrok/rok“ bez toho, aby sme písali tri samostatné dopyty.

### R1-drill a, b: drill-down mesiac → týždeň → deň → časť dňa → hodina

1. **a)** Vybraný mesiac (premenná `drill_month`, napr. `psql -v drill_month=2026-11`) sa rozpadne na
   ISO týždne a dni (`ROLLUP (d.iso_week, d.full_date)`). Každý týždeň má medzisúčet „Σ týždeň“ a stĺpec
   `volno_alebo_sviatok` označuje víkendy a poľské sviatky (1. 11., 11. 11., ...). Takto vidno, ktoré dni
   ťahajú mesačný výsledok.
2. **b)** Deň s najvyššími tržbami v mesiaci sa ďalej rozpadne na časti dňa a hodiny
   (`ROLLUP (t.day_part_sk, t.hour_label)` nad `dim_time`). Ukazuje, kedy počas dňa sa predaj zistí
   (súvisí s plánom snímok každé 3 hodiny).

### R1-drill c: drill-down do anomálie

Dni zvoleného mesiaca so záporným čistým predajom alebo zápornými tržbami (viac vrátených než predaných
miest) sa rozpadnú na predstavenie, kategóriu a pôvod predaja. Tak sa z čísla „−281 ks“ v drill-down a)
stane konkrétne predstavenie a cenová kategória, ktorej sa vrátenie týka.

### R2: roll-up predaja leteniek po geografii

`GROUP BY ROLLUP (ao.country, ao.city, r.route_code)` nad `fact_flight_sale`. Čítanie zhora nadol je
drill-down: krajina (napr. Španielsko) → mesto (Barcelona) → trasa (BCN-KRK). Pre každú úroveň vidíme
počet transakcií, letenky, tržby, priemernú cenu a priemerný predstih nákupu.

### R3: GROUPING SETS

`GROUPING SETS ((typ aerolinky, pásmo vzdialenosti), (typ aerolinky), (pásmo vzdialenosti), ())`
vypočíta štyri pohľady v jednom prechode cez fakt. Je to všeobecnejšia forma `ROLLUP`/`CUBE`
(`CUBE (a, b)` = tieto štyri množiny).

## 3. Analýza plánu vykonania

Analyzovaný dopyt: **Q1 „Kedy kúpiť letenku do Krakowa?“**. Je to najčastejší analytický dopyt nad
najväčším naším faktom a obsahuje spojenia, zoskupenie, medián (`percentile_cont`) aj okennú funkciu.

### 3.1 Postup merania

1. Spustiť `02_etl_load.sql` (aktualizuje štatistiky `ANALYZE` a visibility map `VACUUM`).
2. Na Windows spúšťať cez `-f` a `-o`, nie cez presmerovanie v PowerShelli (skripty si samy nastavia
   `\encoding UTF8`). Pozor: s `-o` idú nadpisy `\echo` na obrazovku, nie do súboru:
   `psql -d krakow_di -f dwh/04_explain.sql -o explain_vystup.txt`
3. Skript spustiť **dvakrát** a do dokumentácie brať druhý beh (teplá cache: `shared hit`, žiadne `read`).
   Prvý beh zachytáva aj čítanie z disku, a to skresľuje porovnanie plánov (pozri 3.6).
4. Do dokumentácie vložiť screenshot plánu A a B (voliteľne vizualizácia cez `FORMAT JSON` na
   explain.dalibo.com) a vyplniť tabuľky nižšie.

### 3.2 Prostredie merania

| Parameter | Hodnota |
|---|---|
| PostgreSQL | 19.0 (x86_64-windows, MSVC) |
| Riadkov `fact_flight_price` / z toho `source` | 324 445 / 206 202 |
| Veľkosť tabuľky / krycieho indexu | 43 MB / 6 MB |
| `work_mem` / paralelní workeri | 4 MB (plán B: 32 MB) / 2 |
| Trasy do KRK / všetky trasy | 18 / 384 |

### 3.3 Ako čítať uzly plánu

| Uzol | Význam |
|---|---|
| `Seq Scan` / `Parallel Seq Scan` | Čítanie celej tabuľky (prípadne paralelne viacerými workermi). |
| `Index Only Scan` | Čítanie iba z indexu, bez prístupu do tabuľky. `Heap Fetches: 0` = všetky stránky sú vo visibility map. |
| `Hash Join` | Menšia tabuľka sa načíta do hašovacej tabuľky v pamäti, väčšia sa ňou prechádza. |
| `Merge Join` | Spojenie dvoch vstupov zoradených podľa kľúča spojenia (tu poradie dodá index). |
| `Nested Loop` + `Memoize` | Pre každý riadok vonkajšej strany sa hľadá zhoda vo vnútornej; `Memoize` si pamätá už nájdené výsledky. |
| `Sort` (`quicksort` / `external merge Disk`) | Triedenie v pamäti, alebo na disku, ak nestačí `work_mem`. |
| `Incremental Sort` | Triedenie, keď je časť kľúča už zoradená (`Presorted Key`). |
| `GroupAggregate` | Agregácia nad zoradeným vstupom (potrebná pre `percentile_cont`). |
| `WindowAgg` | Výpočet okennej funkcie (`first_value ... OVER`). |
| `Gather Merge` | Zlúčenie zoradených výsledkov paralelných workerov. |
| `actual time=a..b rows=r loops=l` | Čas prvého/posledného riadku v ms, skutočný počet riadkov a počet opakovaní uzla. |
| `Buffers: shared hit / read`, `temp read/written` | Stránky (8 kB) z cache / z disku, dočasné súbory pri triedení. |
| `Index Searches` | Počet zostupov v indexe (nový údaj od PostgreSQL 18). |

### 3.4 Rozbor plánu A (pôvodná podoba)

- **Postup:** `Parallel Seq Scan` celého faktu (2 workeri + hlavný proces, 5 481 stránok; filter
  `price_kind = 'source'` odstráni 36 % riadkov) → `Hash Join` s 18 trasami do KRK a s 315 letiskami →
  `Sort` 206 202 riadkov podľa **textových** kľúčov (mesto, kód trasy, textové pásmo) v každom workeri →
  `Gather Merge` → `GroupAggregate` (84 skupín) → `Sort` → `WindowAgg`.
- **Problémy:**
  1. triedenie sa nezmestí do `work_mem` (4 MB) → `external merge Disk` spolu ~10,7 MB
     (4 952 + 3 176 + 2 560 kB; `temp written=1339` stránok),
  2. triedia sa široké riadky s textom (60 B), ktoré vznikli spojením s dimenziami ešte pred agregáciou,
  3. čítanie celej tabuľky, hoci dopyt potrebuje iba 3 stĺpce.
- **Výsledok:** 327,3 ms; 5 522 stránok z cache + 1 339 stránok dočasných súborov; plánovanie 1,6 ms.

### 3.5 Optimalizácie

| # | Zmena | Kde je v kóde | Prečo pomáha |
|---|---|---|---|
| 1 | `ANALYZE` všetkých dimenzií a `VACUUM (ANALYZE)` faktu po každom ETL | `02_etl_load.sql`, koniec | Presné odhady počtu riadkov (pri teste bez neho plánovač odhadol 340 trás namiesto 5); visibility map pre Index Only Scan (`Heap Fetches: 0`). |
| 2 | Agregácia pred spojením (*early aggregation*), zoskupenie podľa `route_key` a celočíselného pásma | Q1 v `03_analytika.sql` | Triedia sa úzke riadky (14 B namiesto 60 B), dimenzie sa pripájajú k 84 riadkom namiesto 206 tisíc. |
| 3 | Krycí čiastočný index `fact_flight_price_source_cov_idx (route_key) INCLUDE (days_to_departure, price_eur) WHERE price_kind = 'source'` | `01_dwh_schema.sql` | Index obsahuje iba potrebné stĺpce a riadky (6 MB oproti 43 MB tabuľky) a vracia ich zoradené podľa trasy, preto stačí `Incremental Sort`. |
| 4 | `SET LOCAL work_mem = '32MB'` pre analytickú reláciu | `04_explain.sql` | Triedenie v pamäti, bez dočasných súborov. |

### 3.6 Plán B (optimalizovaný) a porovnanie

- **Postup:** `Index Only Scan` krycieho indexu (`Heap Fetches: 0`, `Index Searches: 1`) → `Merge Join`
  s 18 trasami (oba vstupy zoradené podľa `route_key`) → `Incremental Sort` v pamäti (presorted key
  `route_key`, max. 1,4 MB) → `GroupAggregate` (84 riadkov) → `Merge Join` s trasami a `Memoize`
  nad letiskami → `Sort` → `WindowAgg`.

Merania (PostgreSQL 19.0, `04_explain.sql`). Prvý beh: plán B čítal index z disku. Druhý beh: teplá cache.

| Metrika | Plán A (2. beh) | Plán B (2. beh) | Zmena | Plán B (1. beh, studená cache) |
|---|---|---|---|---|
| Čas vykonania | 352,0 ms | **193,5 ms** | **−45 %** | 344,1 ms |
| Stránky z cache (`shared hit`) | 4 419 | 847 | | 486 |
| Stránky z disku (`shared read`) | 1 109 | 0 | | 753 |
| Spolu dátových stránok | 5 528 | 847 | **−85 %** | 1 239 |
| Dočasné súbory (`temp written`) | 1 310 str. (~10,5 MB) | 0 | **bez disku** | 0 |
| Prístup k faktu | Parallel Seq Scan (5 481 str.) | Index Only Scan (754 str., 19,6 ms) | | |
| Riadky vstupujúce do spojenia s dimenziami | 206 202 | 84 | | |
| Čas plánovania | 1,4 ms | 0,6 ms | | |

Graf `g11` meria skript `05_grafy.py` samostatne (druhý beh v jeho relácii): A 612 ms → B 342 ms (−44 %),
5 521 → 847 stránok (−85 %), 868 → 0 stránok dočasných súborov. Absolútne časy sa medzi meraniami líšia
(zaťaženie počítača, cache), relatívne zlepšenie je rovnaké.

**Interpretácia:** v prvom meraní bol plán B pomalší iba preto, že jeho index ešte nebol v pamäti
(`read=753`). Pri rovnakých podmienkach (druhý beh) je plán B o 45 % rýchlejší, číta o 85 % menej stránok
a nezapisuje dočasné súbory. Plán A navyše aj v druhom behu čítal 1 109 stránok z disku: 43 MB tabuľky sa
pri ostatnej práci nedrží v cache celá, kým 6 MB index áno. Zvyšných ~110 ms plánu B tvorí `GroupAggregate`
s triedením 206 tisíc hodnôt pre presný medián, ktoré index neodstráni.

### 3.7 Záver (návrh textu)

Zmena poradia operácií (agregácia pred spojením) a krycí čiastočný index skrátili dopyt Q1 o 45 %
(352 → 194 ms), znížili počet čítaných dátových stránok o 85 % a úplne odstránili zápis dočasných súborov
na disk. Meranie zároveň ukázalo, prečo treba porovnávať plány pri rovnakom stave cache: prvý beh
optimalizovaného plánu bol pomalší, lebo index sa čítal z disku. Zvyšný čas tvorí triedenie pre presný medián
(`percentile_cont`). Pri raste dát sú ďalšími krokmi materializovaná agregácia (`MATERIALIZED VIEW` obnovovaný
po ETL), približný medián alebo particionovanie faktu podľa mesiaca pozorovania.
