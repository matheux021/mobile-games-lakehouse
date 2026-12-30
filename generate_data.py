"""Generate a SYNTHETIC mobile-game events dataset (no real user data).

Intentionally includes dirty records (nulls, duplicates, bad values) so the
pipeline's data-quality checks have something real to catch.
"""
import csv, random, uuid
from datetime import datetime, timedelta

random.seed(42)
N_PLAYERS, N_EVENTS = 20_000, 500_000
COUNTRIES = ["BR", "US", "AR", "IE", "MX", "DE", "JP", None]
PLATFORMS = ["ios", "android", "Android", "IOS", None]      # inconsistent casing on purpose
GAMES = ["Sky Racers", "Tiny Farm", "Word Quest", "Zombie Bay"]
EVENT_TYPES = ["session_start", "level_complete", "purchase", "ad_view"]
PRICES = [0.99, 1.99, 4.99, 9.99, 19.99]

players = [f"p{str(i).zfill(6)}" for i in range(N_PLAYERS)]
player_country = {p: random.choice(COUNTRIES) for p in players}
start = datetime(2026, 1, 1)

with open("data/raw_events.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["event_id", "player_id", "game", "event_type", "event_time",
                "country", "platform", "revenue_usd"])
    prev = None
    for _ in range(N_EVENTS):
        if prev and random.random() < 0.01:          # ~1% duplicated rows
            w.writerow(prev); continue
        p = random.choice(players)
        et = random.choices(EVENT_TYPES, weights=[40, 35, 5, 20])[0]
        ts = start + timedelta(seconds=random.randint(0, 120 * 24 * 3600))
        rev = random.choice(PRICES) if et == "purchase" else 0
        row = [str(uuid.UUID(int=random.getrandbits(128))), p, random.choice(GAMES), et,
               ts.strftime("%Y-%m-%d %H:%M:%S"), player_country[p],
               random.choice(PLATFORMS), rev]
        r = random.random()
        if r < 0.005: row[1] = ""                    # missing player_id
        elif r < 0.010: row[7] = -abs(rev or 1)      # negative revenue
        elif r < 0.013: row[4] = "not-a-date"        # corrupted timestamp
        w.writerow(row); prev = row
print("raw_events.csv generated")
