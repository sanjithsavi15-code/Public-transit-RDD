"""Generate synthetic noisy public transit datasets (GPS logs and trip records)
for local testing of the Spark RDD cleaning pipeline.
"""

import argparse
import csv
import os
import random
from datetime import datetime, timedelta


ROUTES = [
    ("R-101", 12.9716, 77.5946),
    ("R-204", 12.9352, 77.6245),
    ("R-305", 13.0358, 77.5970),
    ("R-402", 12.9141, 77.6412),
    ("R-500", 12.9698, 77.7499),
    ("R-610", 12.9982, 77.5530),
    ("R-707", 12.8990, 77.5800),
    ("R-808", 13.0120, 77.6500),
]

STOPS = [f"S-{i:03d}" for i in range(1, 31)]

HEADER = [
    "trip_id",
    "route_id",
    "stop_id",
    "timestamp",
    "latitude",
    "longitude",
    "passenger_count",
    "fare_amount",
    "delay_minutes",
]


def _pick_hour(rng: random.Random) -> int:
    """Sample an hour of day weighted toward morning and evening peak hours."""
    weights = [
        1, 1, 1, 1, 2, 4,   # 00-05
        6, 10, 14, 15, 11, 8,  # 06-11
        7, 7, 6, 7, 9, 13,  # 12-17
        16, 15, 11, 7, 4, 2,   # 18-23
    ]
    return rng.choices(range(24), weights=weights, k=1)[0]


def _generate_valid_row(trip_num: int, rng: random.Random, base_date: datetime) -> list[str]:
    route_id, base_lat, base_lon = rng.choice(ROUTES)
    stop_id = rng.choice(STOPS)
    hour = _pick_hour(rng)
    minute = rng.randint(0, 59)
    second = rng.randint(0, 59)
    ts = base_date.replace(hour=hour, minute=minute, second=second)

    lat = round(base_lat + rng.uniform(-0.04, 0.04), 6)
    lon = round(base_lon + rng.uniform(-0.04, 0.04), 6)

    is_peak = hour in (7, 8, 9, 10, 17, 18, 19, 20)
    passengers = rng.randint(25, 85) if is_peak else rng.randint(4, 40)
    fare = round(rng.uniform(10.0, 85.0), 2)
    delay = round(rng.uniform(2.0, 28.0) if is_peak else rng.uniform(0.0, 12.0), 1)

    return [
        f"TRP-{trip_num:07d}",
        route_id,
        stop_id,
        ts.strftime("%Y-%m-%d %H:%M:%S"),
        str(lat),
        str(lon),
        str(passengers),
        str(fare),
        str(delay),
    ]


def generate_dataset(rows: int, noise: float, output_path: str, seed: int = 42) -> str:
    """Generate a synthetic noisy CSV file and return its resolved path."""
    rng = random.Random(seed)
    base_date = datetime(2026, 11, 15, 0, 0, 0) + timedelta(days=rng.randint(0, 10))

    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)

    valid_pool: list[list[str]] = []
    generated_rows: list[list[str]] = []

    for idx in range(1, rows + 1):
        if rng.random() >= noise:
            row = _generate_valid_row(idx, rng, base_date)
            valid_pool.append(row)
            generated_rows.append(row)
            continue

        category = rng.choice(["malformed", "duplicate", "gps_oob", "logical_anomaly"])

        if category == "duplicate" and valid_pool:
            generated_rows.append(list(rng.choice(valid_pool)))
        elif category == "malformed":
            row = _generate_valid_row(idx, rng, base_date)
            malform_type = rng.choice(["missing_cols", "bad_numeric", "bad_timestamp"])
            if malform_type == "missing_cols":
                generated_rows.append(row[: rng.randint(4, 7)])
            elif malform_type == "bad_numeric":
                col = rng.choice([6, 7, 8])
                row[col] = rng.choice(["N/A", "err", "unknown", ""])
                generated_rows.append(row)
            else:
                row[3] = rng.choice(["2026/99/99", "not-a-date", ""])
                generated_rows.append(row)
        elif category == "gps_oob":
            row = _generate_valid_row(idx, rng, base_date)
            oob_choice = rng.choice(["zero", "extreme_lat", "extreme_lon"])
            if oob_choice == "zero":
                row[4] = "0.0"
                row[5] = "0.0"
            elif oob_choice == "extreme_lat":
                row[4] = str(rng.choice([999.0, -95.5, 45.1234]))
            else:
                row[5] = str(rng.choice([999.0, -200.0, 12.3456]))
            generated_rows.append(row)
        else:
            row = _generate_valid_row(idx, rng, base_date)
            anomaly_type = rng.choice(["neg_fare", "neg_passengers", "extreme_delay"])
            if anomaly_type == "neg_fare":
                row[7] = str(round(rng.uniform(-50.0, -1.0), 2))
            elif anomaly_type == "neg_passengers":
                row[6] = str(rng.randint(-20, -1))
            else:
                row[8] = str(round(rng.uniform(185.0, 600.0), 1))
            generated_rows.append(row)

    with open(output_path, mode="w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(HEADER)
        writer.writerows(generated_rows)

    return os.path.abspath(output_path)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate synthetic noisy public transit CSV data."
    )
    parser.add_argument("--rows", type=int, default=50000, help="Total rows to generate")
    parser.add_argument(
        "--noise", type=float, default=0.15, help="Fraction of dirty rows (0.0 to 1.0)"
    )
    parser.add_argument(
        "--output",
        type=str,
        default="data/raw/transit_raw.csv",
        help="Output CSV file path",
    )
    args = parser.parse_args()

    out_path = generate_dataset(args.rows, args.noise, args.output)
    size_mb = os.path.getsize(out_path) / (1024 * 1024)
    print(f"Generated {args.rows} rows ({args.noise * 100:.1f}% noise) -> {out_path} ({size_mb:.2f} MB)")


if __name__ == "__main__":
    main()
