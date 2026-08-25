#!/usr/bin/env python3
"""Generate synthetic Dutch tourism CSVs for the Databricks ETL demo."""

from __future__ import annotations

import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

SEED = 42
random.seed(SEED)

OUT_DIR = Path(__file__).resolve().parent.parent / "data"
START = date(2024, 1, 1)
END = date(2024, 12, 31)

ATTRACTIONS = [
    {
        "attraction_id": "ATTR001",
        "name": "Efteling",
        "location": "Kaatsheuvel",
        "type": "theme_park",
        "capacity": 35000,
        "opening_date": "1952-05-31",
    },
    {
        "attraction_id": "ATTR002",
        "name": "Van Gogh Museum",
        "location": "Amsterdam",
        "type": "museum",
        "capacity": 6000,
        "opening_date": "1973-06-02",
    },
    {
        "attraction_id": "ATTR003",
        "name": "Kinderdijk",
        "location": "Kinderdijk",
        "type": "historic_site",
        "capacity": 4000,
        "opening_date": "1997-01-01",
    },
    {
        "attraction_id": "ATTR004",
        "name": "Keukenhof",
        "location": "Lisse",
        "type": "nature_outdoor",
        "capacity": 30000,
        "opening_date": "1949-03-15",
    },
    {
        "attraction_id": "ATTR005",
        "name": "Rijksmuseum",
        "location": "Amsterdam",
        "type": "museum",
        "capacity": 10000,
        "opening_date": "1885-07-13",
    },
    {
        "attraction_id": "ATTR006",
        "name": "Rembrandt House Museum",
        "location": "Amsterdam",
        "type": "museum",
        "capacity": 800,
        "opening_date": "1911-06-10",
    },
    {
        "attraction_id": "ATTR007",
        "name": "Walibi Holland",
        "location": "Biddinghuizen",
        "type": "theme_park",
        "capacity": 25000,
        "opening_date": "1971-05-21",
    },
    {
        "attraction_id": "ATTR008",
        "name": "Zaanse Schans",
        "location": "Zaandam",
        "type": "historic_site",
        "capacity": 8000,
        "opening_date": "1961-01-01",
    },
    {
        "attraction_id": "ATTR009",
        "name": "Canal Tours Amsterdam",
        "location": "Amsterdam",
        "type": "nature_outdoor",
        "capacity": 5000,
        "opening_date": "1950-01-01",
    },
    {
        "attraction_id": "ATTR010",
        "name": "Natuurmonumenten Hoge Veluwe",
        "location": "Otterlo",
        "type": "nature_outdoor",
        "capacity": 12000,
        "opening_date": "1935-04-26",
    },
]

# Base ticket prices by attraction (EUR)
BASE_PRICES = {
    "ATTR001": 49.0,
    "ATTR002": 22.0,
    "ATTR003": 12.0,
    "ATTR004": 20.0,
    "ATTR005": 22.5,
    "ATTR006": 17.5,
    "ATTR007": 42.0,
    "ATTR008": 0.0,  # free outdoor area, some paid elements
    "ATTR009": 18.0,
    "ATTR010": 12.95,
}

# Typical visit durations (minutes) by type
DURATION_RANGES = {
    "theme_park": (180, 420),
    "museum": (60, 180),
    "historic_site": (45, 150),
    "nature_outdoor": (60, 240),
}

WEATHER = ["sunny", "cloudy", "rainy", "windy", "foggy", "snowy"]

# visitor_type variants — intentional messiness
VISITOR_TYPE_CLEAN = ["local", "international", "group"]
VISITOR_TYPE_MESSY = {
    "local": ["local", "Local", "LOCAL", "lokaal", "Lokaal", " local "],
    "international": ["international", "International", "INTERNATIONAL", "Internationaal", "intl"],
    "group": ["group", "Group", "GROUP", "groep", "Groep"],
}

REVIEW_TEXTS_EN = [
    "Amazing experience, will come back!",
    "Crowded but worth it.",
    "Great for kids and adults alike.",
    "A bit overpriced for what you get.",
    "Beautiful architecture and exhibits.",
    "Staff were helpful and friendly.",
    "Long queues, arrive early.",
    "Perfect day out with the family.",
    "Disappointing food options.",
    "One of the best attractions in NL.",
    "Would recommend to anyone visiting.",
    "Not as good as expected.",
    "Stunning views throughout.",
    "Educational and fun.",
    "Skip if short on time.",
]

REVIEW_TEXTS_NL = [
    "Geweldige ervaring, kom zeker terug!",
    "Druk maar het waard.",
    "Leuk voor kinderen en volwassenen.",
    "Een beetje te duur voor wat je krijgt.",
    "Mooie architectuur en tentoonstellingen.",
    "Personeel was behulpzaam en vriendelijk.",
    "Lange rijen, kom vroeg.",
    "Perfecte dag uit met het gezin.",
    "Teleurstellende eetgelegenheden.",
    "Een van de beste attracties in NL.",
    "Aanrader voor iedereen die Nederland bezoekt.",
    "Niet zo goed als verwacht.",
    "Prachtige uitzichten overal.",
    "Leerzaam en leuk.",
    "Sla over als je weinig tijd hebt.",
]

EMOJIS = ["", " \u2b50", " \U0001f44d", " \U0001f525", " \U0001f622", " \U0001f389", " \U0001f3a1"]


def seasonality_weight(d: date) -> float:
    """Higher weight in summer, lower in winter. Keukenhof peaks in spring."""
    month = d.month
    # base: Jan=0.4 ... Jul/Aug=1.5 ... Dec=0.5
    base = {
        1: 0.40,
        2: 0.45,
        3: 0.70,
        4: 1.10,
        5: 1.25,
        6: 1.35,
        7: 1.50,
        8: 1.50,
        9: 1.15,
        10: 0.85,
        11: 0.50,
        12: 0.55,
    }[month]
    # weekend bump
    if d.weekday() >= 5:
        base *= 1.25
    return base


def weather_for_date(d: date) -> str:
    month = d.month
    if month in (12, 1, 2):
        choices = ["cloudy", "rainy", "foggy", "snowy", "windy", "sunny"]
        weights = [0.30, 0.25, 0.15, 0.10, 0.15, 0.05]
    elif month in (6, 7, 8):
        choices = ["sunny", "cloudy", "rainy", "windy", "foggy", "snowy"]
        weights = [0.45, 0.25, 0.15, 0.12, 0.03, 0.00]
    else:
        choices = ["sunny", "cloudy", "rainy", "windy", "foggy", "snowy"]
        weights = [0.30, 0.30, 0.20, 0.15, 0.05, 0.00]
    return random.choices(choices, weights=weights, k=1)[0]


def attraction_day_weight(attr_id: str, d: date) -> float:
    """Keukenhof is mostly spring; theme parks stronger in summer."""
    w = 1.0
    if attr_id == "ATTR004":  # Keukenhof
        if d.month in (3, 4, 5):
            w = 2.5
        else:
            w = 0.15
    elif attr_id in ("ATTR001", "ATTR007"):  # theme parks
        if d.month in (6, 7, 8):
            w = 1.4
        elif d.month in (12, 1):
            w = 0.7
    elif attr_id in ("ATTR002", "ATTR005", "ATTR006"):  # museums
        if d.month in (11, 12, 1, 2):
            w = 1.2  # indoor preference in winter
    return w


def corrupt_unicode(text: str) -> str:
    """Inject a few corrupted unicode sequences."""
    replacements = [
        ("e", "\ufffd"),
        ("a", "\u0000"),
        (" ", "\ufffe"),
        ("o", "\ud800"),  # lone surrogate — may be escaped on write
    ]
    char, bad = random.choice(replacements)
    if char in text:
        return text.replace(char, bad, 1)
    return text + "\ufffd"


def daterange(start: date, end: date):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def write_attractions():
    path = OUT_DIR / "attractions.csv"
    fields = ["attraction_id", "name", "location", "type", "capacity", "opening_date"]
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for row in ATTRACTIONS:
            writer.writerow(row)
    print(f"Wrote {path} ({len(ATTRACTIONS)} rows)")


def generate_visits(n_target: int = 75000) -> list[dict]:
    days = list(daterange(START, END))
    attr_by_id = {a["attraction_id"]: a for a in ATTRACTIONS}

    # Build weighted day/attraction draws
    day_weights = []
    day_attr_pairs = []
    for d in days:
        sw = seasonality_weight(d)
        for a in ATTRACTIONS:
            aw = attraction_day_weight(a["attraction_id"], d)
            w = sw * aw
            if w > 0:
                day_attr_pairs.append((d, a["attraction_id"]))
                day_weights.append(w)

    visits = []
    visit_id = 1
    for _ in range(n_target):
        d, attr_id = random.choices(day_attr_pairs, weights=day_weights, k=1)[0]
        attr = attr_by_id[attr_id]
        dur_lo, dur_hi = DURATION_RANGES[attr["type"]]
        duration = random.randint(dur_lo, dur_hi)

        vt_clean = random.choices(
            VISITOR_TYPE_CLEAN, weights=[0.40, 0.45, 0.15], k=1
        )[0]
        vt = random.choice(VISITOR_TYPE_MESSY[vt_clean])

        base = BASE_PRICES[attr_id]
        if vt_clean == "group":
            price = round(base * 0.85 * random.uniform(0.95, 1.05), 2)
        elif vt_clean == "local":
            price = round(base * 0.90 * random.uniform(0.95, 1.05), 2)
        else:
            price = round(base * random.uniform(0.95, 1.10), 2)

        weather = weather_for_date(d)
        date_str = d.isoformat()

        visits.append(
            {
                "visit_id": f"V{visit_id:06d}",
                "attraction_id": attr_id,
                "visit_date": date_str,
                "visitor_type": vt,
                "duration_minutes": duration,
                "ticket_price_eur": price,
                "weather_condition": weather,
                "_ingest_ts": datetime(2024, 12, 31, 23, 0, 0)
                + timedelta(seconds=visit_id),  # synthetic ingest order
            }
        )
        visit_id += 1

    # --- inject messiness ---
    n = len(visits)

    # ~5% duplicate visit_ids (same record appears twice)
    n_dup = int(n * 0.05)
    dup_indices = random.sample(range(n), n_dup)
    for idx in dup_indices:
        clone = dict(visits[idx])
        # slightly later ingest ts so silver can keep "latest"
        clone["_ingest_ts"] = visits[idx]["_ingest_ts"] + timedelta(seconds=1)
        visits.append(clone)

    # ~3% nulls in ticket_price
    n_null_price = int(n * 0.03)
    for idx in random.sample(range(n), n_null_price):
        visits[idx]["ticket_price_eur"] = None

    # ~7% nulls in weather_condition
    n_null_weather = int(n * 0.07)
    for idx in random.sample(range(n), n_null_weather):
        visits[idx]["weather_condition"] = None

    # ~2% outliers (duration > 600 or < 5)
    n_outlier = int(n * 0.02)
    for i, idx in enumerate(random.sample(range(n), n_outlier)):
        if i % 2 == 0:
            visits[idx]["duration_minutes"] = random.randint(601, 900)
        else:
            visits[idx]["duration_minutes"] = random.randint(1, 4)

    # ~50 records with DD/MM/YYYY instead of ISO
    for idx in random.sample(range(n), 50):
        d = date.fromisoformat(visits[idx]["visit_date"])
        visits[idx]["visit_date"] = d.strftime("%d/%m/%Y")

    random.shuffle(visits)
    return visits


def write_visits(visits: list[dict]):
    path = OUT_DIR / "visits.csv"
    fields = [
        "visit_id",
        "attraction_id",
        "visit_date",
        "visitor_type",
        "duration_minutes",
        "ticket_price_eur",
        "weather_condition",
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for row in visits:
            out = {k: row[k] for k in fields}
            if out["ticket_price_eur"] is None:
                out["ticket_price_eur"] = ""
            if out["weather_condition"] is None:
                out["weather_condition"] = ""
            writer.writerow(out)
    print(f"Wrote {path} ({len(visits)} rows)")


def generate_reviews(visits: list[dict]) -> list[dict]:
    # Only unique visit_ids for review linkage (use first occurrence)
    seen = {}
    for v in visits:
        if v["visit_id"] not in seen:
            seen[v["visit_id"]] = v

    unique = list(seen.values())
    # ~60k reviews from ~75k unique visits ≈ 80% coverage
    n_reviews = 60000
    sampled = random.sample(unique, min(n_reviews, len(unique)))

    reviews = []
    for i, v in enumerate(sampled, start=1):
        rating = random.choices([1, 2, 3, 4, 5], weights=[0.05, 0.08, 0.17, 0.35, 0.35], k=1)[0]

        if random.random() < 0.55:
            text = random.choice(REVIEW_TEXTS_EN)
        else:
            text = random.choice(REVIEW_TEXTS_NL)

        if random.random() < 0.25:
            text = text + random.choice(EMOJIS)

        # ~10% missing review_text
        if random.random() < 0.10:
            text = None

        # ~1% corrupted unicode
        if text is not None and random.random() < 0.01:
            text = corrupt_unicode(text)

        # review_date: usually same day or shortly after; sometimes lag
        try:
            if "/" in v["visit_date"]:
                visit_d = datetime.strptime(v["visit_date"], "%d/%m/%Y").date()
            else:
                visit_d = date.fromisoformat(v["visit_date"])
        except ValueError:
            visit_d = START

        lag_days = random.choices(
            [0, 1, 2, 3, 5, 7, 14, 30],
            weights=[0.40, 0.25, 0.15, 0.08, 0.05, 0.04, 0.02, 0.01],
            k=1,
        )[0]
        review_d = visit_d + timedelta(days=lag_days)
        if review_d > END:
            review_d = END

        reviews.append(
            {
                "review_id": f"R{i:06d}",
                "visit_id": v["visit_id"],
                "rating": rating,
                "review_text": text if text is not None else "",
                "review_date": review_d.isoformat(),
            }
        )

    random.shuffle(reviews)
    return reviews


def write_reviews(reviews: list[dict]):
    path = OUT_DIR / "reviews.csv"
    fields = ["review_id", "visit_id", "rating", "review_text", "review_date"]
    with path.open("w", newline="", encoding="utf-8") as f:
        # errors='replace' so lone surrogates don't blow up
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for row in reviews:
            # ensure writeable text
            text = row["review_text"]
            if text:
                text = text.encode("utf-8", errors="replace").decode("utf-8")
            writer.writerow(
                {
                    "review_id": row["review_id"],
                    "visit_id": row["visit_id"],
                    "rating": row["rating"],
                    "review_text": text,
                    "review_date": row["review_date"],
                }
            )
    print(f"Wrote {path} ({len(reviews)} rows)")


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    write_attractions()
    visits = generate_visits(75000)
    write_visits(visits)
    reviews = generate_reviews(visits)
    write_reviews(reviews)

    # quick sanity stats
    unique_vids = len({v["visit_id"] for v in visits})
    print(f"\nSanity: {len(visits)} visit rows, {unique_vids} unique visit_ids, {len(reviews)} reviews")


if __name__ == "__main__":
    main()
