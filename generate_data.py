import os
import math
import argparse
from datetime import datetime, timedelta

import pandas as pd
import numpy as np


COUNTRIES = ["US", "CA", "UK", "BD", "IN", "DE", "FR"]
DEVICES = ["mobile", "desktop", "tablet"]
EVENT_TYPES = ["click", "view", "purchase", "cart", "login"]


def make_chunk(start_id: int, rows: int, seed: int) -> pd.DataFrame:
    rng = np.random.default_rng(seed)

    user_ids = rng.integers(1, 500_001, size=rows)
    session_ids = rng.integers(1, 2_000_001, size=rows)

    base_time = datetime(2025, 1, 1)
    seconds_offset = rng.integers(0, 90 * 24 * 3600, size=rows)
    event_ts = [base_time + timedelta(seconds=int(x)) for x in seconds_offset]

    countries = rng.choice(
        COUNTRIES,
        size=rows,
        p=[0.35, 0.08, 0.10, 0.12, 0.20, 0.08, 0.07]
    )
    devices = rng.choice(
        DEVICES,
        size=rows,
        p=[0.65, 0.28, 0.07]
    )
    event_types = rng.choice(
        EVENT_TYPES,
        size=rows,
        p=[0.30, 0.32, 0.08, 0.10, 0.20]
    )

    amount = np.round(rng.lognormal(mean=3.0, sigma=1.0, size=rows), 2)

    return pd.DataFrame({
        "event_id": np.arange(start_id, start_id + rows, dtype=np.int64),
        "user_id": user_ids,
        "session_id": session_ids,
        "event_ts": event_ts,
        "country": countries,
        "device_type": devices,
        "event_type": event_types,
        "amount": amount
    })


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic event data.")
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--output", type=str, default="data")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--chunks", type=int, default=10)
    args = parser.parse_args()

    os.makedirs(args.output, exist_ok=True)

    rows_per_chunk = math.ceil(args.rows / args.chunks)
    written = 0

    for i in range(args.chunks):
        remaining = args.rows - written
        if remaining <= 0:
            break

        current_rows = min(rows_per_chunk, remaining)
        df = make_chunk(
            start_id=written + 1,
            rows=current_rows,
            seed=args.seed + i
        )

        out_file = os.path.join(args.output, f"part_{i:03d}.parquet")
        df.to_parquet(out_file, index=False)
        written += current_rows
        print(f"Wrote {current_rows} rows -> {out_file}")

    print(f"Done. Total rows written: {written}")


if __name__ == "__main__":
    main()