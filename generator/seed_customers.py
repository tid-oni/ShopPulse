"""Génère le référentiel clients (données personnelles fictives, Faker) dans PostgreSQL "shop".

Un client par user_id du mois d'octobre 2019. Les noms, emails et téléphones sont entièrement
synthétiques : aucune donnée personnelle réelle n'est utilisée.
Usage : python -m generator.seed_customers [--force]
"""
import argparse
import io
import os
import time
import unicodedata

import numpy as np
import psycopg2
import pyarrow.parquet as pq
from faker import Faker

USERS = "/opt/shoppulse/data/prepared/users"
CHUNK = 200_000
DOMAINS = ["gmail.com", "yahoo.fr", "hotmail.com", "outlook.fr", "menara.ma", "orange.fr"]


def ascii_slug(s: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", s.lower()) if c.isalnum() and ord(c) < 128)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true", help="vide la table avant de la remplir")
    args = ap.parse_args()

    conn = psycopg2.connect(os.environ["SHOP_DB_URL"])
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM customers")
    if cur.fetchone()[0] > 0 and not args.force:
        print("customers déjà rempli (utiliser --force pour régénérer)")
        return
    if args.force:
        cur.execute("TRUNCATE customers")

    ids = pq.read_table(USERS).column("user_id").to_numpy()
    n = len(ids)
    print(f"{n} clients à générer")

    fake = Faker("fr_FR")
    Faker.seed(42)
    rng = np.random.default_rng(42)
    first = np.array([fake.first_name() for _ in range(3000)])
    last = np.array([fake.last_name() for _ in range(3000)])
    cities = np.array(["Casablanca", "Rabat", "Marrakech", "Fès", "Tanger", "Agadir", "Meknès", "Oujda",
                       "Kénitra", "Tétouan", "Salé", "Mohammedia", "El Jadida", "Paris", "Lyon"])
    city_p = np.array([18, 10, 9, 8, 8, 6, 5, 4, 4, 4, 6, 3, 3, 6, 6], dtype=float)
    city_p /= city_p.sum()

    t0 = time.time()
    for start in range(0, n, CHUNK):
        chunk = ids[start:start + CHUNK]
        m = len(chunk)
        fn = first[rng.integers(0, len(first), m)]
        ln = last[rng.integers(0, len(last), m)]
        dom = np.array(DOMAINS)[rng.integers(0, len(DOMAINS), m)]
        city = cities[rng.choice(len(cities), m, p=city_p)]
        consent = rng.random(m) < 0.62
        phone = rng.integers(10_000_000, 99_999_999, m)
        prefix = rng.choice(["06", "07"], m)
        # date d'inscription : entre janvier 2018 et fin septembre 2019
        created = np.datetime64("2019-10-01") - rng.integers(1, 640, m).astype("timedelta64[D]")

        buf = io.StringIO()
        for i in range(m):
            email = f"{ascii_slug(fn[i])}.{ascii_slug(ln[i])}{chunk[i] % 997}@{dom[i]}"
            ts = f"{created[i]} 10:00:00+00"
            buf.write(f"{chunk[i]}\t{fn[i]}\t{ln[i]}\t{email}\t{prefix[i]}{phone[i]}\t{city[i]}\t"
                      f"{'t' if consent[i] else 'f'}\t{ts}\t{ts}\n")
        buf.seek(0)
        cur.copy_expert(
            "COPY customers (customer_id, first_name, last_name, email, phone, city, marketing_consent, "
            "created_at, updated_at) FROM STDIN", buf)
        conn.commit()
        print(f"  {min(start + CHUNK, n)}/{n} ({time.time() - t0:.0f}s)")

    print(f"terminé en {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
