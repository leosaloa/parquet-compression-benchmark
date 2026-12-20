# Parquet compression benchmark

How much space does ZSTD level 3 save over Snappy, and what does it cost in write time?

## Local example

On 2026-12-19 UTC, ZSTD used 31.9% fewer bytes and took 38.8% longer to write by median wall time. Median reads differed by less than 1 ms. See [all 16 measurements](demo.json) for variation and execution order.

| Codec | File bytes | Write (ms) | Read (ms) |
| --- | ---: | ---: | ---: |
| Snappy (default) | 7,490,393 | 82.16 | 19.12 |
| ZSTD (3) | 5,100,065 | 113.99 | 18.18 |

These are medians across eight rounds on a Linux x86_64 workspace with Python 3.12.16 and PyArrow 20.0.0. Host load and storage performance were uncontrolled. The workload is synthetic and these numbers cannot predict production performance.

## Run locally

Use Python 3.12 in a writable checkout. The following commands use Bash.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest -v
python benchmark.py > run.json
```

The last command uses the demo defaults. To change the workload, run
`python benchmark.py --rows 100000 --group-size 10000 --rounds 4`.
Use an even round count to balance which codec runs first. JSON samples appear in execution order. Temporary Parquet files are removed after validation.

## Method

1. Build one Arrow table of 500,000 events with seed 42. Event IDs increase sequentially. User IDs and durations are uniform integers in [0, 50000) and [0, 60000). Actions follow an 80/15/5 split in expectation for view/save/share.
2. Warm up once per codec (ZSTD first), discard both samples, then alternate Snappy-first and ZSTD-first pairs. Use the same table, dictionary setting, statistics and 65,536-row groups throughout. The final group holds 41,248 rows.
3. Time each fresh file write through close and immediately time a full single-threaded Parquet read through close with Python's monotonic performance counter. No fsync or cache eviction is requested. Reads may benefit from the OS page cache. Writes include buffering and do not measure durable flush latency.
4. Outside the timers, verify every column chunk's footer codec, group boundaries and exact ordered table equality including schema metadata against the shared input. Any mismatch aborts the run. Record file length in bytes including the footer, independent of filesystem block allocation.
