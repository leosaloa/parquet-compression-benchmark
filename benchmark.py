"""Compare two Parquet encodings on the same in-memory events."""
import argparse
import json
import platform
import random
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from time import perf_counter_ns

import pyarrow as pa
import pyarrow.parquet as pq

LEVELS = {"snappy": None, "zstd": 3}
SEED = 42


def events(rows):
    rng = random.Random(SEED)
    return pa.table({
        "event_id": pa.array(range(rows), type=pa.int64()),
        "user_id": pa.array([rng.randrange(50000) for _ in range(rows)], pa.int32()),
        "action": rng.choices(["view", "save", "share"], [80, 15, 5], k=rows),
        "duration_ms": pa.array([rng.randrange(60000) for _ in range(rows)], pa.int32()),
    })


def trial(table, path, codec, group_size):
    start = perf_counter_ns()
    pq.write_table(table, path, compression=codec, compression_level=LEVELS[codec],
                   row_group_size=group_size, use_dictionary=True, write_statistics=True)
    written = perf_counter_ns()
    with pq.ParquetFile(path) as reader:
        decoded = reader.read(use_threads=False)
        metadata = reader.metadata
    end = perf_counter_ns()

    if not table.equals(decoded, check_metadata=True):
        raise ValueError("Round-trip mismatch")
    groups = [metadata.row_group(i) for i in range(metadata.num_row_groups)]
    expected = [min(group_size, len(table) - i) for i in range(0, len(table), group_size)]
    if [g.num_rows for g in groups] != expected:
        raise ValueError("Unexpected row groups")
    observed = {g.column(i).compression for g in groups for i in range(g.num_columns)}
    if observed != {codec.upper()}:
        raise ValueError(f"Unexpected codecs: {observed}")
    return dict(codec=codec, footer_codec=observed.pop(), groups=len(groups),
                bytes=path.stat().st_size, write_ms=(written-start)/1e6,
                read_ms=(end-written)/1e6)


def run(rows, rounds, group_size):
    table = events(rows)
    samples = []
    with tempfile.TemporaryDirectory(dir=".") as folder:
        for index in range(rounds + 1):
            order = list(LEVELS)
            if index % 2 == 0:
                order.reverse()
            for codec in order:
                path = Path(folder) / f"{index}-{codec}.parquet"
                result = trial(table, path, codec, group_size)
                path.unlink()
                if index:
                    samples.append(dict(round=index, **result))
    summary = {
        codec: {key: median(s[key] for s in samples if s["codec"] == codec)
                for key in ("bytes", "write_ms", "read_ms")}
        for codec in LEVELS
    }
    return dict(utc=datetime.now(timezone.utc).isoformat(), os=platform.system(),
                architecture=platform.machine(), python=platform.python_version(),
                pyarrow=pa.__version__, rows=rows, rounds=rounds, seed=SEED,
                group_size=group_size, levels=LEVELS, warmups_per_codec=1,
                median=summary, samples=samples)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=500000)
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--group-size", type=int, default=65536)
    args = parser.parse_args()
    if min(vars(args).values()) < 1 or args.rounds % 2:
        parser.error("Use positive values and an even number of rounds")
    print(json.dumps(run(**vars(args)), indent=2))
