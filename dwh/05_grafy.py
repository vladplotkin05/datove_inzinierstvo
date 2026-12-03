"""Grafy pre technickú dokumentáciu a prezentáciu z dátového skladu dwh.*

Každý graf sa uloží ako PNG (300 dpi, pomer 16:9, vhodné do Wordu aj do prezentácie) a dáta,
z ktorých vznikol, ako list v jednom Excel súbore (grafy/data_grafov.xlsx).

Spustenie (z koreňa projektu):
    uv run --with pandas --with matplotlib --with openpyxl python dwh/05_grafy.py \
        --dsn "postgresql://POUZIVATEL:HESLO@localhost:5432/krakow_di"

Pripojenie: --dsn, inak premenná prostredia DATABASE_URL, inak štandardné PG* premenné.
Voliteľne --mesiac 2026-11 (mesiac pre drill-down graf) a --bez-explain (preskočí meranie plánov).
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import matplotlib
import matplotlib.dates
import matplotlib.ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import psycopg  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402
from matplotlib.ticker import FuncFormatter, PercentFormatter  # noqa: E402

# --- Vizuálny štýl (jedna paleta pre všetky grafy) -----------------------------------------
MODRA = "#257de0"      # kategória 1: náš tím / hlavná séria / reálne dáta
ORANZOVA = "#f47230"   # kategória 2: porovnávaná séria / simulované dáta
SIVA = "#9c9c9c"       # neutrálne: iné tímy, kontext
CERVENA = "#ec4647"    # záporné hodnoty (diverzná škála)
TEXT = "#191919"
TEXT2 = "#666666"
MRIEZKA = "#e6e6e6"
DIVERZNA = LinearSegmentedColormap.from_list("lacnejsie_drahsie", ["#1b64be", "#efefef", "#ec4647"])

plt.rcParams.update({
    "font.family": "DejaVu Sans",          # obsahuje slovenskú diakritiku
    "font.size": 11,
    "axes.titlesize": 15,
    "axes.titleweight": "bold",
    "axes.titlelocation": "left",
    "axes.titlepad": 26,
    "axes.edgecolor": MRIEZKA,
    "axes.labelcolor": TEXT2,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.color": MRIEZKA,
    "grid.linewidth": 0.8,
    "xtick.color": TEXT2,
    "ytick.color": TEXT2,
    "text.color": TEXT,
    "legend.frameon": False,
    "figure.dpi": 100,
    "savefig.dpi": 300,
    "savefig.bbox": "tight",
})
VELKOST = (11, 6.2)  # 16:9

EUR = FuncFormatter(lambda v, _: f"{v:,.0f} €".replace(",", " "))
TIS = FuncFormatter(lambda v, _: f"{v:,.0f}".replace(",", " "))


def sk(v: float, des: int = 1, znamienko: bool = False) -> str:
    """Číslo v slovenskom formáte: medzera ako oddeľovač tisícov, desatinná čiarka."""
    t = f"{v:+,.{des}f}" if znamienko else f"{v:,.{des}f}"
    return t.replace(",", " ").replace(".", ",")


def podnadpis(ax, text: str) -> None:
    """Druhý riadok nadpisu: čo graf ukazuje a z akých dát."""
    ax.text(0, 1.02, text, transform=ax.transAxes, fontsize=10.5, color=TEXT2, va="bottom")


def zdroj(fig, text: str) -> None:
    fig.text(0.01, -0.02, text, fontsize=8.5, color=TEXT2, ha="left", va="top")


class Grafy:
    def __init__(self, conn: psycopg.Connection, vystup: Path, mesiac: str):
        self.conn = conn
        self.vystup = vystup
        self.mesiac = mesiac
        self.data: dict[str, pd.DataFrame] = {}

    def q(self, sql: str, params: tuple = ()) -> pd.DataFrame:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            cols = [c.name for c in cur.description]
            df = pd.DataFrame(cur.fetchall(), columns=cols)
        for c in df.columns:  # Decimal -> float pre matplotlib
            if df[c].dtype == object and len(df) and type(df[c].dropna().iloc[0]).__name__ == "Decimal":
                df[c] = df[c].astype(float)
        return df

    def uloz(self, fig, nazov: str, df: pd.DataFrame) -> None:
        fig.savefig(self.vystup / f"{nazov}.png", facecolor="white")
        plt.close(fig)
        self.data[nazov[:31]] = df
        print(f"  ✓ {nazov}.png ({len(df)} riadkov dát)")

    # ---------------------------------------------------------------------------------------
    def g01_krivka_ceny(self):
        df = self.q("""
            SELECT f.days_to_departure AS dni,
                   count(*) AS pozorovani,
                   percentile_cont(0.25) WITHIN GROUP (ORDER BY f.price_eur) AS p25,
                   percentile_cont(0.50) WITHIN GROUP (ORDER BY f.price_eur) AS median,
                   percentile_cont(0.75) WITHIN GROUP (ORDER BY f.price_eur) AS p75
              FROM dwh.fact_flight_price f
              JOIN dwh.dim_route r ON r.route_key = f.route_key
             WHERE f.price_kind = 'source' AND r.is_to_krakow AND f.price_eur IS NOT NULL
               AND f.days_to_departure BETWEEN 0 AND 90
             GROUP BY 1 ORDER BY 1""")
        if df.empty:
            return
        fig, ax = plt.subplots(figsize=VELKOST)
        ax.fill_between(df.dni, df.p25, df.p75, color=MODRA, alpha=0.15, linewidth=0,
                        label="stredných 50 % cien (25.–75. percentil)")
        ax.plot(df.dni, df["median"], color=MODRA, linewidth=2, label="medián ceny")
        ax.invert_xaxis()
        ax.set_xlabel("dni do odletu")
        ax.set_ylabel("cena letenky")
        ax.yaxis.set_major_formatter(EUR)
        ax.set_ylim(bottom=0)
        ax.set_title("Kedy kúpiť letenku do Krakowa?")
        podnadpis(ax, "Medián ceny zo zdroja podľa počtu dní do odletu, všetky trasy do KRK")
        ax.legend(loc="upper left")
        posledny_tyzden = df[df.dni <= 6]["median"].mean()
        skoro = df[df.dni >= 60]["median"].mean()
        if pd.notna(posledny_tyzden) and pd.notna(skoro) and skoro > 0:
            ax.annotate(f"posledný týždeň: +{(posledny_tyzden / skoro - 1) * 100:.0f} % oproti 60+ dňom",
                        xy=(3, posledny_tyzden), xytext=(35, posledny_tyzden * 1.05),
                        color=TEXT, fontsize=10,
                        arrowprops={"arrowstyle": "-", "color": TEXT2, "linewidth": 0.8})
        zdroj(fig, "Zdroj: dwh.fact_flight_price (price_kind = 'source'), Travelpayouts a Ryanair.")
        self.uloz(fig, "g01_krivka_ceny_podla_predstihu", df)

    def g02_heatmapa_tras(self):
        df = self.q("""
            WITH b AS (
                SELECT r.route_code AS trasa,
                       CASE WHEN f.days_to_departure >= 60 THEN 1 WHEN f.days_to_departure >= 30 THEN 2
                            WHEN f.days_to_departure >= 14 THEN 3 WHEN f.days_to_departure >= 7 THEN 4
                            ELSE 5 END AS pasmo,
                       f.price_eur
                  FROM dwh.fact_flight_price f
                  JOIN dwh.dim_route r ON r.route_key = f.route_key
                 WHERE f.price_kind = 'source' AND r.is_to_krakow AND f.price_eur IS NOT NULL
            ), a AS (
                SELECT trasa, pasmo, count(*) n, avg(price_eur) priemer FROM b GROUP BY 1, 2
            )
            SELECT a.trasa, a.pasmo, a.n, a.priemer,
                   100 * (a.priemer / first_value(a.priemer) OVER (PARTITION BY a.trasa ORDER BY a.pasmo) - 1)
                       AS zmena_pct,
                   min(a.pasmo) OVER (PARTITION BY a.trasa) AS prve_pasmo,
                   sum(a.n) OVER (PARTITION BY a.trasa) AS n_trasa
              FROM a ORDER BY 1, 2""")
        df = df[(df.n_trasa >= 200) & (df.prve_pasmo == 1)]  # iba trasy s dátami od 60+ dní
        if df.empty:
            return
        piv = df.pivot(index="trasa", columns="pasmo", values="zmena_pct")
        piv = piv.loc[piv[piv.columns.max()].sort_values().index]  # zoradiť podľa posledného pásma
        pasma = {1: "60+ dní", 2: "30–59", 3: "14–29", 4: "7–13", 5: "0–6 dní"}
        hranica = max(abs(piv.min().min()), abs(piv.max().max()), 1)
        fig, ax = plt.subplots(figsize=(11, max(4.5, 0.42 * len(piv) + 1.6)))
        im = ax.imshow(piv.values, cmap=DIVERZNA, vmin=-hranica, vmax=hranica, aspect="auto")
        ax.set_xticks(range(len(piv.columns)), [pasma[c] for c in piv.columns])
        ax.set_yticks(range(len(piv.index)), piv.index)
        ax.grid(False)
        for s in ax.spines.values():
            s.set_visible(False)
        for i in range(piv.shape[0]):
            for j in range(piv.shape[1]):
                v = piv.values[i, j]
                if pd.notna(v):
                    popis = "základ" if j == 0 else ("0 %" if round(v) == 0 else f"{v:+.0f} %")
                    ax.text(j, i, popis, ha="center", va="center", fontsize=9,
                            color="white" if abs(v) > hranica * 0.6 else TEXT)
        ax.set_xlabel("nákup pred odletom")
        ax.set_title("O koľko zdražie letenka, keď ju kúpite neskôr")
        podnadpis(ax, "Zmena priemernej ceny oproti nákupu 60+ dní vopred, trasy do KRK s ≥ 200 pozorovaniami")
        cb = fig.colorbar(im, ax=ax, shrink=0.8, format=PercentFormatter(decimals=0))
        cb.outline.set_visible(False)
        cb.set_label("modrá = lacnejšie, červená = drahšie", color=TEXT2)
        zdroj(fig, "Zdroj: dwh.fact_flight_price, dim_route.")
        self.uloz(fig, "g02_heatmapa_zdrazenia_tras", df)

    def g03_prirazka(self):
        df = self.q("""
            WITH sell AS (
                SELECT s.load_factor, s.price / src.price AS prirazka
                  FROM dwh.fact_flight_price s
                 CROSS JOIN LATERAL (SELECT x.price FROM dwh.fact_flight_price x
                                      WHERE x.offer_key = s.offer_key AND x.price_kind = 'source'
                                        AND x.observed_at <= s.observed_at
                                      ORDER BY x.observed_at DESC LIMIT 1) src
                 WHERE s.price_kind = 'selling' AND s.load_factor IS NOT NULL AND src.price > 0
            )
            SELECT least(width_bucket(load_factor, 0, 1, 10), 10) AS pasmo, count(*) AS pozorovani,
                   100 * (avg(prirazka) - 1) AS navysenie_pct,
                   (SELECT corr(load_factor, prirazka) FROM sell) AS r
              FROM sell GROUP BY 1 ORDER BY 1""")
        if df.empty:
            return
        df["obsadenost"] = [f"{(p - 1) * 10}–{p * 10} %" for p in df.pasmo]
        fig, ax = plt.subplots(figsize=VELKOST)
        bars = ax.bar(df.obsadenost, df.navysenie_pct, color=MODRA, width=0.7)
        for b, v in zip(bars, df.navysenie_pct, strict=False):
            ax.text(b.get_x() + b.get_width() / 2, v + 0.3, f"{sk(v, 1, True)} %", ha="center", fontsize=9.5)
        ax.yaxis.set_major_formatter(PercentFormatter(decimals=0))
        ax.set_xlabel("obsadenosť lietadla")
        ax.set_ylabel("prirážka k cene zo zdroja")
        ax.grid(axis="x", visible=False)
        ax.set_title("Generátor zdražuje letenky až od 50 % obsadenosti")
        podnadpis(ax, f"Priemerná prirážka predajnej ceny nad cenou zo zdroja · korelácia r = {df.r.iloc[0]:.2f} "
                      f"({int(df.pozorovani.sum()):,} cien)".replace(",", " "))
        zdroj(fig, "Zdroj: dwh.fact_flight_price (selling vs. posledná source cena tej istej ponuky).")
        self.uloz(fig, "g03_prirazka_podla_obsadenosti", df)

    def g04_krivka_vypredania(self):
        df = self.q("""
            WITH base AS (
                SELECT f.days_to_performance AS dni, f.seats_available,
                       max(f.seats_available) OVER (PARTITION BY f.performance_key, f.category_key) AS v_predaji
                  FROM dwh.fact_theater_availability f
                  JOIN dwh.dim_theater t ON t.theater_key = f.theater_key
                 WHERE t.is_own AND f.days_to_performance BETWEEN 0 AND 60
            )
            SELECT dni, count(*) AS snimok,
                   100.0 * sum(seats_available) / nullif(sum(v_predaji), 0) AS volne_pct
              FROM base GROUP BY 1 ORDER BY 1""")
        if df.empty:
            return
        df["vyhladene"] = df.volne_pct.rolling(7, center=True, min_periods=3).mean()
        fig, ax = plt.subplots(figsize=VELKOST)
        ax.plot(df.dni, df.volne_pct, color=MODRA, alpha=0.3, linewidth=1, label="denná hodnota")
        ax.plot(df.dni, df.vyhladene, color=MODRA, linewidth=2, label="7-dňový kĺzavý priemer")
        ax.invert_xaxis()
        ax.set_ylim(0, 105)
        ax.yaxis.set_major_formatter(PercentFormatter(decimals=0))
        ax.set_xlabel("dni do predstavenia")
        ax.set_ylabel("zostávajúce voľné miesta (max. v predaji = 100 %)")
        ax.set_title("Ako sa vypredáva Teatr Słowackiego")
        podnadpis(ax, "Podiel voľných miest z najvyššieho pozorovaného počtu v predaji, reálne snímky dostupnosti")
        ax.legend(loc="lower left")
        zdroj(fig, "Zdroj: dwh.fact_theater_availability (snímky každé 3 hodiny).")
        self.uloz(fig, "g04_krivka_vypredania_divadla", df)

    def g05_realne_vs_simulovane(self):
        df = self.q("""
            SELECT d.day_of_week, d.day_name_sk AS den,
                   coalesce(sum(f.quantity) FILTER (WHERE s.sales_origin = 'real'), 0)      AS realne,
                   coalesce(sum(f.quantity) FILTER (WHERE s.sales_origin = 'simulated'), 0) AS simulovane
              FROM dwh.fact_theater_sale f
              JOIN dwh.dim_source s ON s.source_key = f.source_key
              JOIN dwh.dim_date d ON d.date_key = f.performance_date_key
             GROUP BY 1, 2 ORDER BY 1""")
        if df.empty:
            return
        fig, ax = plt.subplots(figsize=VELKOST)
        x = range(len(df))
        w = 0.38
        b1 = ax.bar([i - w / 2 - 0.01 for i in x], df.realne, w, color=MODRA, label="reálne (zo snímok)")
        b2 = ax.bar([i + w / 2 + 0.01 for i in x], df.simulovane, w, color=ORANZOVA,
                    label="simulované (generátor)")
        for bars in (b1, b2):
            for b in bars:
                ax.text(b.get_x() + b.get_width() / 2, b.get_height(), f"{b.get_height():,.0f}".replace(",", " "),
                        ha="center", va="bottom", fontsize=8.5, color=TEXT2)
        ax.set_xticks(list(x), df.den)
        ax.yaxis.set_major_formatter(TIS)
        ax.set_ylabel("predané vstupenky (čisté, po vrátení)")
        ax.grid(axis="x", visible=False)
        ax.set_title("Generátor podceňuje víkendové predstavenia")
        podnadpis(ax, "Predané vstupenky podľa dňa v týždni predstavenia: reálne vs. simulované predaje")
        ax.legend(loc="upper left")
        zdroj(fig, "Zdroj: dwh.fact_theater_sale, dim_source.sales_origin.")
        self.uloz(fig, "g05_divadlo_realne_vs_simulovane", df)

    def g06_cena_za_100km(self):
        df = self.q("""
            WITH u AS (
                SELECT 'tuke-krakow'::text AS tim, route_key, airline_key, price_eur
                  FROM dwh.fact_flight_price WHERE price_kind = 'source'
                UNION ALL
                SELECT s.team, f.route_key, f.airline_key, f.price_eur
                  FROM dwh.fact_market_flight_obs f JOIN dwh.dim_source s ON s.source_key = f.source_key
                 WHERE f.is_direct IS DISTINCT FROM false  -- iba priame lety, ako naše trasy
            )
            SELECT ad.city AS mesto, u.tim, count(*) AS pozorovani, count(DISTINCT r.route_key) AS tras,
                   100 * avg(u.price_eur / r.distance_km) AS eur_za_100_km
              FROM u
              JOIN dwh.dim_route r   ON r.route_key = u.route_key
              JOIN dwh.dim_airport ad ON ad.airport_key = r.destination_airport_key
              JOIN dwh.dim_airline a ON a.airline_key = u.airline_key
             WHERE a.is_low_cost AND u.price_eur > 0 AND r.distance_km > 0
             GROUP BY 1, 2 HAVING count(*) >= 20
             ORDER BY eur_za_100_km""")
        if df.empty:
            return
        df["popis"] = df.mesto + " (" + df.tim + ")"
        fig, ax = plt.subplots(figsize=VELKOST)
        farby = [MODRA if t == "tuke-krakow" else SIVA for t in df.tim]
        podozrive = df.eur_za_100_km > 3 * df.eur_za_100_km.min()
        bars = ax.barh(df.popis, df.eur_za_100_km, color=farby, height=0.6)
        for b, v, pod in zip(bars, df.eur_za_100_km, podozrive, strict=False):
            if pod:
                b.set_hatch("///")
                b.set_edgecolor("white")
            ax.text(v + 0.3, b.get_y() + b.get_height() / 2,
                    f"{sk(v, 2)} €" + ("  ⚠ podozrivé dáta zdroja" if pod else ""),
                    va="center", fontsize=9.5, color=TEXT)
        ax.invert_yaxis()
        ax.set_xlabel("priemerná cena za 100 km letu (nízkonákladové aerolinky)")
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f} €"))
        ax.grid(axis="y", visible=False)
        najlacnejsie = df.iloc[0]
        ax.set_title("Kraków je najlacnejšia destinácia v skupine" if najlacnejsie.tim == "tuke-krakow"
                     else f"Najlacnejšia destinácia: {najlacnejsie.mesto}")
        podnadpis(ax, "Cena priamej letenky za 100 km: naše trasy do KRK (modrá) "
                      "vs. mestá iných tímov z data lake (sivá)")
        zdroj(fig, "Zdroj: dwh.fact_flight_price ∪ dwh.fact_market_flight_obs, vzdialenosť z dim_route.distance_km. "
                   "Šrafované: hodnota > 3× minimum, pravdepodobná chyba dát zdroja (pozri Q7b).")
        self.uloz(fig, "g06_cena_za_100km_podla_mesta", df)

    def g07_drilldown_dni(self):
        df = self.q("""
            SELECT d.full_date AS den, d.is_weekend OR d.is_holiday_pl AS volno,
                   sum(f.quantity) AS cisty_predaj_ks, sum(f.revenue_eur) AS trzby_eur
              FROM dwh.fact_theater_sale f
              JOIN dwh.dim_date d ON d.date_key = f.detected_date_key
             WHERE d.year_month = %s
             GROUP BY 1, 2 ORDER BY 1""", (self.mesiac,))
        if df.empty:
            return
        fig, ax = plt.subplots(figsize=VELKOST)
        farby = [CERVENA if v < 0 else MODRA for v in df.trzby_eur]
        ax.bar(df.den, df.trzby_eur, color=farby, width=0.75)
        ax.axhline(0, color=TEXT2, linewidth=0.8)
        ax.yaxis.set_major_formatter(EUR)
        ax.set_ylabel("čisté tržby za deň")
        ax.grid(axis="x", visible=False)
        for _, r in df[df.trzby_eur < 0].iterrows():
            ax.annotate(f"{r.den:%d. %m.}: {r.cisty_predaj_ks:+,.0f} ks, {r.trzby_eur:+,.0f} €".replace(",", " "),
                        xy=(r.den, r.trzby_eur), xytext=(0, -18), textcoords="offset points",
                        ha="center", fontsize=9.5, color=TEXT)
        ax.margins(y=0.15)
        ax.xaxis.set_major_locator(matplotlib.dates.WeekdayLocator(byweekday=0))  # pondelky
        ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%d. %m."))
        ax.set_title(f"Drill-down: tržby divadla po dňoch ({self.mesiac})")
        podnadpis(ax, "Čistý predaj vstupeniek (predané − vrátené); červená = deň s viac vrátenými než predanými")
        zdroj(fig, "Zdroj: dwh.fact_theater_sale, dim_date (reálne aj simulované predaje).")
        self.uloz(fig, "g07_drilldown_trzby_po_dnoch", df)

    def g08_trzby_krajiny(self):
        df = self.q("""
            SELECT ao.country AS krajina, sum(f.quantity) AS leteniek, sum(f.total_price_eur) AS trzby_eur
              FROM dwh.fact_flight_sale f
              JOIN dwh.dim_route r ON r.route_key = f.route_key
              JOIN dwh.dim_airport ao ON ao.airport_key = r.origin_airport_key
             WHERE ao.country IS NOT NULL AND ao.airport_key > 0
             GROUP BY 1 ORDER BY 3 DESC""")
        if df.empty:
            return
        fig, ax = plt.subplots(figsize=VELKOST)
        bars = ax.barh(df.krajina, df.trzby_eur / 1000, color=MODRA, height=0.6)
        for b, t, n in zip(bars, df.trzby_eur, df.leteniek, strict=False):
            ax.text(b.get_width() * 1.01, b.get_y() + b.get_height() / 2,
                    f"{sk(t / 1e6, 2)} mil. € · {sk(n, 0)} leteniek", va="center", fontsize=9.5)
        ax.invert_yaxis()
        ax.set_xlabel("tržby (tis. €)")
        ax.xaxis.set_major_formatter(TIS)
        ax.grid(axis="y", visible=False)
        ax.margins(x=0.25)
        ax.set_title("Roll-up: tržby z leteniek podľa krajiny odletu")
        podnadpis(ax, "Úroveň „krajina“ hierarchie krajina > mesto > trasa (simulovaný predaj generátora)")
        zdroj(fig, "Zdroj: dwh.fact_flight_sale, dim_route, dim_airport.")
        self.uloz(fig, "g08_rollup_trzby_podla_krajiny", df)

    def g09_data_lake(self):
        df = self.q("""
            SELECT s.team || ' / ' || s.channel AS zdroj, count(*) AS sprav, sum(f.item_count) AS zaznamov,
                   sum(f.payload_bytes) / 1048576.0 AS mb
              FROM dwh.fact_lake_message f JOIN dwh.dim_source s ON s.source_key = f.source_key
             GROUP BY 1 ORDER BY 3 DESC""")
        if df.empty:
            return
        fig, ax = plt.subplots(figsize=VELKOST)
        farby = [MODRA if z.startswith("tuke-krakow") else SIVA for z in df.zdroj]
        bars = ax.barh(df.zdroj, df.zaznamov, color=farby, height=0.6)
        ax.set_xscale("log")
        for b, n, mb, s in zip(bars, df.zaznamov, df.mb, df.sprav, strict=False):
            objem = f"{sk(mb, 0)} MB" if mb >= 1 else f"{sk(mb * 1024, 0)} kB"
            ax.text(b.get_width() * 1.15, b.get_y() + b.get_height() / 2,
                    f"{sk(n, 0)} záznamov · {sk(s, 0)} správ · {objem}", va="center", fontsize=9.5)
        ax.invert_yaxis()
        ax.set_xlabel("počet záznamov (logaritmická os)")
        ax.set_xlim(left=max(1, df.zaznamov.min() / 3), right=df.zaznamov.max() * 400)  # miesto na popisy
        ax.xaxis.set_major_locator(matplotlib.ticker.LogLocator(base=10, numticks=6))
        ax.xaxis.set_minor_locator(matplotlib.ticker.NullLocator())
        ax.xaxis.set_major_formatter(TIS)
        ax.grid(axis="y", visible=False)
        ax.set_title("Čo sme zozbierali do data lake")
        podnadpis(ax, "Záznamy, správy a objem podľa tímu a kanála (modrá = naše vlastné udalosti z Kafky)")
        zdroj(fig, "Zdroj: dwh.fact_lake_message, dim_source.")
        self.uloz(fig, "g09_data_lake_podla_timu", df)

    def g10_stream(self):
        df = self.q("""
            SELECT d.full_date AS den, et.domain AS domena, count(*) AS udalosti
              FROM dwh.fact_stream_event f
              JOIN dwh.dim_event_type et ON et.event_type_key = f.event_type_key
              JOIN dwh.dim_date d ON d.date_key = f.occurred_date_key
             GROUP BY 1, 2 ORDER BY 1""")
        if df.empty:
            return
        piv = df.pivot(index="den", columns="domena", values="udalosti").fillna(0)
        nazvy = {"flight": ("letenky", MODRA), "theater": ("divadlo", ORANZOVA)}
        domeny = [d for d in ("flight", "theater") if d in piv.columns]
        # Rôzny rád veličín: malé násobky (každá doména vlastná os), nie dve osi v jednom grafe.
        fig, axes = plt.subplots(len(domeny), 1, figsize=VELKOST, sharex=True, squeeze=False)
        for ax, d in zip(axes[:, 0], domeny, strict=False):
            nazov, farba = nazvy[d]
            ax.plot(piv.index, piv[d], color=farba, linewidth=2)
            ax.fill_between(piv.index, piv[d], color=farba, alpha=0.1, linewidth=0)
            ax.set_ylabel(f"{nazov}\n(udalostí/deň)")
            ax.yaxis.set_major_formatter(TIS)
            ax.set_ylim(bottom=0)
        axes[0, 0].set_title("Stream udalostí v čase")
        podnadpis(axes[0, 0], f"Počet udalostí publikovaných do Kafky za deň · spolu {int(df.udalosti.sum()):,}"
                              .replace(",", " "))
        axes[-1, 0].xaxis.set_major_locator(matplotlib.dates.WeekdayLocator(byweekday=0))  # pondelky
        axes[-1, 0].xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%d. %m."))
        zdroj(fig, "Zdroj: dwh.fact_stream_event, dim_event_type.")
        self.uloz(fig, "g10_stream_udalosti_v_case", df)

    def g11_explain(self):
        """Zmeria plán A a B (rovnaké dopyty ako 04_explain.sql), vždy druhý beh = teplá cache."""
        sql_a = """
            WITH obs AS (
                SELECT ao.city AS m, r.route_code AS t,
                       CASE WHEN f.days_to_departure >= 60 THEN '1' WHEN f.days_to_departure >= 30 THEN '2'
                            WHEN f.days_to_departure >= 14 THEN '3' WHEN f.days_to_departure >= 7 THEN '4'
                            ELSE '5' END AS p, f.price_eur
                  FROM dwh.fact_flight_price f
                  JOIN dwh.dim_route r ON r.route_key = f.route_key
                  JOIN dwh.dim_airport ao ON ao.airport_key = r.origin_airport_key
                 WHERE f.price_kind = 'source' AND r.is_to_krakow AND f.price_eur IS NOT NULL
            ), agg AS (
                SELECT m, t, p, count(*), avg(price_eur) AS a,
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY price_eur), min(price_eur), max(price_eur)
                  FROM obs GROUP BY m, t, p)
            SELECT *, a / first_value(a) OVER (PARTITION BY t ORDER BY p) FROM agg ORDER BY t, p"""
        sql_b = """
            WITH obs AS (
                SELECT f.route_key,
                       CASE WHEN f.days_to_departure >= 60 THEN 1 WHEN f.days_to_departure >= 30 THEN 2
                            WHEN f.days_to_departure >= 14 THEN 3 WHEN f.days_to_departure >= 7 THEN 4
                            ELSE 5 END AS p,
                       count(*), avg(f.price_eur) AS a,
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY f.price_eur), min(f.price_eur), max(f.price_eur)
                  FROM dwh.fact_flight_price f
                 WHERE f.price_kind = 'source' AND f.price_eur IS NOT NULL
                   AND f.route_key IN (SELECT route_key FROM dwh.dim_route WHERE is_to_krakow)
                 GROUP BY 1, 2)
            SELECT ao.city, r.route_code, o.*, o.a / first_value(o.a) OVER (PARTITION BY r.route_code ORDER BY o.p)
              FROM obs o JOIN dwh.dim_route r USING (route_key)
              JOIN dwh.dim_airport ao ON ao.airport_key = r.origin_airport_key
             ORDER BY r.route_code, o.p"""
        nastavenia = {
            "A: pôvodný dopyt": ["SET LOCAL enable_indexonlyscan = off", "SET LOCAL enable_indexscan = off",
                                 "SET LOCAL enable_bitmapscan = off"],
            "B: optimalizovaný": ["SET LOCAL work_mem = '32MB'"],
        }
        riadky = []
        for nazov, sql in (("A: pôvodný dopyt", sql_a), ("B: optimalizovaný", sql_b)):
            for beh in (1, 2):
                with self.conn.transaction():
                    with self.conn.cursor() as cur:
                        for s in nastavenia[nazov]:
                            cur.execute(s)
                        cur.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql)
                        plan = cur.fetchone()[0]
                        plan = plan if isinstance(plan, list) else json.loads(plan)
                        p = plan[0]["Plan"]
                        riadky.append({
                            "plan": nazov, "beh": beh, "cas_ms": plan[0]["Execution Time"],
                            "shared_hit": p.get("Shared Hit Blocks", 0), "shared_read": p.get("Shared Read Blocks", 0),
                            "temp_written": p.get("Temp Written Blocks", 0),
                        })
        df = pd.DataFrame(riadky)
        tepla = df[df.beh == 2].reset_index(drop=True)
        tepla["stranky"] = tepla.shared_hit + tepla.shared_read
        fig, axes = plt.subplots(1, 3, figsize=VELKOST)
        metriky = [("cas_ms", "čas vykonania (ms)"), ("stranky", "čítané dátové stránky (8 kB)"),
                   ("temp_written", "dočasné súbory (stránky)")]
        for ax, (stlpec, popis) in zip(axes, metriky, strict=False):
            hodnoty = tepla[stlpec].astype(float)
            fmt = "{:,.1f}" if stlpec == "cas_ms" else "{:,.0f}"
            bars = ax.bar(["A", "B"], hodnoty, color=[SIVA, MODRA], width=0.6)
            for b, v in zip(bars, hodnoty, strict=False):
                ax.text(b.get_x() + b.get_width() / 2, v, fmt.format(v).replace(",", " ").replace(".", ","),
                        ha="center", va="bottom", fontsize=10)
            a, b_ = hodnoty.iloc[0], hodnoty.iloc[1]
            if a > 0:  # zmena B oproti A
                ax.text(1, max(a, b_) * 1.12, f"{(b_ / a - 1) * 100:+.0f} %", ha="center",
                        fontsize=11, fontweight="bold", color=TEXT)
            ax.set_ylim(0, max(hodnoty.max() * 1.25, 1))
            ax.set_title(popis, fontsize=11, fontweight="normal", pad=8)
            ax.grid(axis="x", visible=False)
            ax.yaxis.set_major_formatter(FuncFormatter(
                lambda v, _, f=fmt: f.format(v).replace(",", " ").replace(".", ",")))
        fig.suptitle("Optimalizácia dopytu Q1: plán A vs. plán B", x=0.01, ha="left",
                     fontsize=15, fontweight="bold")
        fig.text(0.01, 0.905, "EXPLAIN (ANALYZE, BUFFERS), druhý beh (teplá cache). "
                              "A = pôvodný dopyt, B = agregácia pred spojením + krycí index",
                 fontsize=10.5, color=TEXT2)
        fig.subplots_adjust(top=0.78, wspace=0.35)
        zdroj(fig, "Zdroj: meranie skriptom 05_grafy.py na dwh.fact_flight_price.")
        self.uloz(fig, "g11_explain_plan_a_vs_b", df)

    def excel(self) -> None:
        cesta = self.vystup / "data_grafov.xlsx"
        with pd.ExcelWriter(cesta, engine="openpyxl") as xw:
            for nazov, df in self.data.items():
                df2 = df.copy()
                for c in df2.columns:  # Excel nepodporuje časové pásma
                    if isinstance(df2[c].dtype, pd.DatetimeTZDtype):
                        df2[c] = df2[c].dt.tz_localize(None)
                df2.to_excel(xw, sheet_name=nazov, index=False)
                ws = xw.sheets[nazov]
                for col in ws.columns:
                    ws.column_dimensions[col[0].column_letter].width = max(
                        12, min(40, max(len(str(c.value or "")) for c in col) + 2))
        print(f"  ✓ {cesta.name} ({len(self.data)} listov)")


def main() -> None:
    ap = argparse.ArgumentParser(description="Grafy z dátového skladu dwh.*")
    ap.add_argument("--dsn", default=os.environ.get("DATABASE_URL", ""), help="pripojenie k PostgreSQL")
    ap.add_argument("--mesiac", default="2026-11", help="mesiac pre drill-down graf (YYYY-MM)")
    ap.add_argument("--vystup", default=str(Path(__file__).parent / "grafy"), help="priečinok pre grafy")
    ap.add_argument("--bez-explain", action="store_true", help="nemerať plány vykonania (graf g11)")
    args = ap.parse_args()

    vystup = Path(args.vystup)
    vystup.mkdir(parents=True, exist_ok=True)
    with psycopg.connect(args.dsn, autocommit=True) as conn:
        conn.execute("SET client_encoding = 'UTF8'")
        g = Grafy(conn, vystup, args.mesiac)
        print(f"Grafy do {vystup}:")
        kroky = [g.g01_krivka_ceny, g.g02_heatmapa_tras, g.g03_prirazka, g.g04_krivka_vypredania,
                 g.g05_realne_vs_simulovane, g.g06_cena_za_100km, g.g07_drilldown_dni, g.g08_trzby_krajiny,
                 g.g09_data_lake, g.g10_stream]
        if not args.bez_explain:
            kroky.append(g.g11_explain)
        for krok in kroky:
            try:
                krok()
            except Exception as e:  # jeden zlyhaný graf nezastaví ostatné
                print(f"  ✗ {krok.__name__}: {e}")
        g.excel()


if __name__ == "__main__":
    main()
