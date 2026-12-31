#!/usr/bin/env bash
# Reproduce the final report suites or the sketch planner comparison.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
python="${BD40_PYTHON:-python}"
advanced=false
if [[ "${1:-}" == "--advanced" ]]; then
  advanced=true
  shift
fi
output="${1:-out/evaluation}"
archive=data/dimacs9-NY.tar.bz2
edges=data/dimacs9-NY/edges.tsv

mkdir -p data/dimacs9-NY
if [[ ! -s "$edges" ]]; then
  if [[ ! -s "$archive" ]]; then
    curl --fail --location --retry 2 \
      https://konect.unamur.be/files/download.tsv.dimacs9-NY.tar.bz2 -o "$archive.part"
    mv "$archive.part" "$archive"
  fi
  tar -xOjf "$archive" dimacs9-NY/out.dimacs9-NY | tail -n +2 > "$edges.part"
  mv "$edges.part" "$edges"
fi

# Gzip files are unsplittable in Spark. Four deliberately uneven files let
# the partitioner face skew that a normally split local text file may hide.
skewed=data/dimacs9-NY/skewed
"$python" - "$edges" "$skewed" <<'PY'
import gzip
import itertools
from pathlib import Path
import sys

source, output = map(Path, sys.argv[1:])
output.mkdir(exist_ok=True)
with source.open("rb") as edges:
    count = sum(1 for _ in edges)
    edges.seek(0)
    small = count // 20
    for index, size in enumerate([count - 3 * small, small, small, small]):
        target = output / f"edges-{index}.tsv.gz"
        partial = target.with_suffix(".tmp")
        with gzip.open(partial, "wb") as shard:
            shard.writelines(itertools.islice(edges, size))
        partial.replace(target)
PY
if $advanced; then
  "$python" scripts/run.py --inputs "$skewed" --algos pagerank --iters 10 \
    --modes baseline rebalance sketch --repeats 2 --out "$output/advanced/results.csv"
  "$python" scripts/plot.py --input "$output/advanced/results.csv"
  exit
fi

"$python" scripts/run.py --inputs grid:16 --algos cc sssp --repeats 2 --out "$output/grid/results.csv"
"$python" scripts/run.py --inputs rmat:2048:16000 --algos pagerank --repeats 2 --out "$output/rmat/results.csv"
"$python" scripts/run.py --inputs "$edges" --algos pagerank --iters 10 --repeats 2 --out "$output/ny/results.csv"
"$python" scripts/run.py --inputs grid:80 --algos cc --modes baseline adaptive --repeats 1 \
  --master 'local[2]' --parts 4 --memory 768m --timeout 65 --allow-failures --out "$output/stress_test/results.csv"
"$python" scripts/run.py --inputs "$skewed" --algos pagerank --iters 10 \
  --modes baseline rebalance --repeats 2 --out "$output/ny_skewed/results.csv"
for suite in grid rmat ny stress_test ny_skewed; do
  "$python" scripts/plot.py --input "$output/$suite/results.csv"
done
