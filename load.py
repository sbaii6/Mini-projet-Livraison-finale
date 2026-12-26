import argparse, gzip, json, re, time
from itertools import islice

import psycopg2
from psycopg2.extras import execute_values

from common import env

EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")
PHONE = re.compile(r"\+?\d[\d ().-]{8,}\d")


def clean(s):
    s = (s or "").replace("\x00", "")
    return PHONE.sub("[TEL]", EMAIL.sub("[EMAIL]", s))


def row(line):
    r = json.loads(line)
    return (r.get("user_id"), r.get("asin"), r.get("parent_asin"), r.get("rating"),
            clean(r.get("title")), clean(r.get("text")), r.get("verified_purchase"),
            r.get("helpful_vote", r.get("helpful_votes", 0)),
            r.get("timestamp", r.get("sort_timestamp")))


p = argparse.ArgumentParser()
p.add_argument("file")
p.add_argument("--limit", type=int, default=50000, help="0 = tout le fichier")
p.add_argument("--skip", type=int, default=0)
p.add_argument("--live", action="store_true", help="un avis par seconde")
a = p.parse_args()

db = psycopg2.connect(host="localhost", port=5433, dbname="amazon",
                      user="app", password=env()["POSTGRES_PASSWORD"])
cur = db.cursor()
cur.execute("""CREATE TABLE IF NOT EXISTS reviews(
    id BIGSERIAL PRIMARY KEY, user_id TEXT, asin TEXT, parent_asin TEXT,
    rating REAL, title TEXT, review_text TEXT, verified BOOLEAN,
    helpful_vote INT, ts BIGINT)""")
db.commit()

SQL = """INSERT INTO reviews(user_id, asin, parent_asin, rating, title,
         review_text, verified, helpful_vote, ts) VALUES %s"""
total, size = 0, 1 if a.live else 5000
with gzip.open(a.file, "rt", encoding="utf-8") as f:
    lines = islice(f, a.skip, a.skip + a.limit if a.limit else None)
    while batch := [row(l) for l in islice(lines, size)]:
        execute_values(cur, SQL, batch)
        db.commit()
        total += len(batch)
        print(f"\r{total} avis insérés", end="", flush=True)
        if a.live:
            time.sleep(1)
