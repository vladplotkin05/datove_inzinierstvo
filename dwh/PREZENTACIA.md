# Štruktúra záverečnej prezentácie (10–12 minút)

**Príbeh v jednej vete:** z dát, ktoré zbierame naživo (my aj ďalšie tri tímy), sme postavili sklad, ktorý
odpovedá na otázky o cenách a dopyte okolo Krakowa, a v tých odpovediach sme našli aj chyby v dátach.

Zásady: nadpis každého snímku je **tvrdenie** (čo si má poslucháč zapamätať), nie téma. Jeden snímok =
jedna myšlienka = jeden obrázok. Čísla zaokrúhľovať. Simulované dáta vždy nahlas pomenovať.

| # | Čas | Nadpis snímku (tvrdenie) | Vizuál | Hovoriaci |
|---|---|---|---|---|
| 1 | 0:20 | Kraków: letenky a divadlo od zberu po analýzu | titulný snímok | A |
| 2 | 0:45 | Za 8 týždňov sme zozbierali 8 miliónov záznamov | 4 veľké čísla | A |
| 3 | 1:15 | Dáta tečú cez jeden stream ku všetkým | diagram architektúry | A |
| 4 | 1:00 | Každý tím posiela dáta inak, my ich prijmeme všetky | `g09` | A |
| 5 | 1:30 | Sklad: 8 faktov, 11 spoločných dimenzií | ER diagram `dwh` | B |
| 6 | 1:15 | Posledný týždeň pred odletom zdvojnásobí cenu | `g01` (+ `g02` v zálohe) | B |
| 7 | 1:15 | Simulácia vieme odlíšiť od reality a vidíme jej chyby | `g03` vľavo, `g05` vpravo | B |
| 8 | 1:00 | Kraków je najlacnejšia destinácia, ale nie všetkým dátam sa dá veriť | `g06` | A |
| 9 | 1:00 | Drill-down odhalil anomáliu, ktorú mesačný súčet skryl | `g07` + výrez R1-drill c | B |
| 10 | 1:00 | Optimalizácia: o 78 % menej čítaných stránok | `g11` | B |
| 11 | 0:45 | Čo sme sa naučili | 3 body | A |
| 12 | 0:20 | Ďakujeme, otázky | odkaz na repozitár/API | A |
| | **11:40** | | | |

## Obsah snímkov a čo povedať

**1 Titul.** Tím, predmet, dátum. Jedna veta: „Ukážeme, ako sme z dát o letenkách a divadle v Krakowe
postavili dátový sklad a čo nám povedal.“

**2 Čísla na úvod.** Štyri dlaždice: 4 927 ponúk leteniek (16 trás do KRK) · 422 tisíc udalostí v Kafke ·
601 tisíc správ v data lake · 7,85 mil. záznamov od iných tímov. „Všetky ceny a dostupnosť sú reálne,
predaje leteniek simuluje náš generátor, ako žiadalo zadanie.“

**3 Architektúra.** Zdroje → zberače → PostgreSQL → Kafka → (tímy, API, data lake) → DWH. Zdôvodniť Kafku
jednou vetou: log s históriou, iné tímy čítajú od začiatku. Nerozprávať o každom kontajneri.

**4 Data lake.** Tím 4 REST, tím 5 S3 a webhook, tím 7 SSE: tri tímy, štyri protokoly, žiadna koordinácia.
Lake ukladá všetko bez zmeny; normalizuje až sklad. Spomenúť objem tímu 5 (6,5 GB) a výpadok SSE tímu 7.

**5 Dátový sklad.** ER diagram so zvýraznenými faktmi. Tri vlastnosti ETL: idempotentné (dá sa spustiť
znova), inkrementálne (vodoznak), čistí dáta (časové pásma letísk, meny podľa ECB, chybné časy tímu 5,
deduplikácia 93 % opakovaných snímok divadiel).

**6 Kedy kúpiť letenku.** Krivka mediánu ceny podľa dní do odletu. „Do 14 dní pred odletom sa cena takmer
nemení, posledný týždeň stojí na typickej trase o 102 % viac. Najviac Charleroi, +192 %.“

**7 Simulácia vs. realita.** Vľavo: generátor zdražuje až od 50 % obsadenosti, korelácia 0,83, takže funguje
podľa návrhu. Vpravo: reálne sa najviac predáva na víkend, generátor víkend podceňuje o polovicu, a to je
konkrétny návrh na zlepšenie. Pointa: sklad rozlišuje pôvod dát (`sales_origin`).

**8 Porovnanie miest.** 5,06 € za 100 km do Krakowa vs. 5,23 € Rím, 8,61 € Dublin a 9,89 € Praha (iba priame lety;
95 % záznamov tímu 5 sú lety s prestupmi, preto ich porovnanie vynecháva). „Integrácia dát iných tímov umožnila
porovnanie a zároveň ukázala, kde dátam nemožno veriť.“

**9 Drill-down.** November po dňoch: 20. 11. čistý predaj −281 vstupeniek. Mesiac → týždeň → deň →
predstavenie. „V mesačnom súčte to nie je vidieť, drill-down to našiel za tri kroky.“ (Ukázať riadok
R1-drill c s konkrétnym predstavením.)

**10 Výkon.** Plán A vs. B: agregácia pred spojením + krycí index. Menej čítaných stránok, žiadne triedenie
na disku. Čas povedať úprimne podľa teplého behu; ak je zrýchlenie malé, vysvetliť, že zvyšok tvorí triedenie
pre presný medián.

**11 Čo sme sa naučili.** (1) Bez dohody medzi tímami je normalizácia hlavná práca skladu. (2) Pôvod dát
(reálne/simulované) musí byť v modeli od začiatku. (3) Kódovanie a časové pásma sú tiché zdroje chýb
(príklad: diakritika na Windows, časy bez pásma u tímu 5).

**12 Záver.** Poďakovanie, otázky.

## Záložné snímky (po otázkach)

- `g02` heatmapa zdražovania podľa trás
- `g04` krivka vypredania divadla
- `g08` roll-up tržieb podľa krajín
- `g10` stream udalostí v čase
- tabuľka faktov a ich zrna
- plán vykonania A/B (screenshot)

## Pravdepodobné otázky a krátke odpovede

- **Prečo súhvezdie faktov a nie jedna hviezda?** Rôzne zrná (cena ponuky, predaj, snímka divadla, správa
  lake); spoločné dimenzie umožňujú porovnania naprieč hviezdami (Q4, Q5).
- **Prečo SCD typ 1?** História cien a stavov je vo faktoch (každé pozorovanie je riadok), dimenzie nesú
  iba aktuálny popis.
- **Ako je ETL idempotentné?** Prirodzené kľúče zo zdroja s UNIQUE a `ON CONFLICT`; lake cez `obs_hash`
  a vodoznak s prekryvom.
- **Sú predaje leteniek reálne?** Nie, simuluje ich generátor (požiadavka zadania); v sklade sú označené
  `sales_origin = 'simulated'`.
- **Prečo nie korelácia letenky–divadlo?** Predaj leteniek je simulovaný nezávisle od programu; metóda je
  pripravená pre reálne dáta.

## Príprava

- [ ] grafy z posledného behu `05_grafy.py` (PNG 300 dpi, 16:9, priamo do snímkov)
- [ ] čísla na snímkoch 2, 6–10 skontrolovať proti `analitika_vystup.txt`
- [ ] generálka so stopkami: cieľ 11:00–11:40, rezerva na otázky
- [ ] záloha: PDF verzia prezentácie a grafy offline (bez závislosti od servera)
