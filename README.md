# BD-40 — Reducing lineage and shuffle overheads for iterative GraphX algorithms

This Scala and Spark GraphX project compares checkpoint and edge-partition policies on fixed-iteration PageRank, weakly connected components (WCC), and directed single-source shortest paths (SSSP). The final report is available in [Word](BD40_Final_Report.docx) and [Markdown](REPORT.md). The formatted Review 1 submission report is [BD-40-Review-1-Submission-References-Formatted.docx](BD-40-Review-1-Submission-References-Formatted.docx).

## Run locally

Use Java 17, Python 3.9+, and Linux, macOS, or Ubuntu through Windows Subsystem for Linux. On this Windows workspace, open Ubuntu and run `cd /mnt/d/BD40_project` first. A venv can live on the Linux filesystem.

```bash
python3 -m venv ~/.local/share/bd40-venv
source ~/.local/share/bd40-venv/bin/activate
python -m pip install -r requirements.txt
```

Run a quick comparison, including a completed checkpoint and a partition search. The runner compiles Scala using the jars included with PySpark 3.5.8.

```bash
python scripts/run.py --inputs grid:5 --algos cc --modes baseline full \
  --repeats 1 --master 'local[2]' --parts 2 --out out/smoke/results.csv
python scripts/plot.py --input out/smoke/results.csv
```

Run the default matrix of 60 Spark processes and draw charts.

```bash
python scripts/run.py --out out/benchmark/results.csv
python scripts/plot.py --input out/benchmark/results.csv
```

Reproduce the experiment suites in the final report. This downloads the public New York edge list from [KONECT](https://konect.unamur.be/networks/dimacs9-NY/) on the first run (skipped if `data/dimacs9-NY/edges.tsv` is already present) and writes to `out/evaluation/` by default. Pass a custom directory as the first argument (or set `BD40_PYTHON` if your virtual environment is not activated).

```bash
bash scripts/evaluate.sh
```

## Experiment controls

| Mode | Checkpoint policy | Edge partitioning |
| --- | --- | --- |
| `baseline` | Disabled | Original |
| `fixed` | Every five supersteps by default | Original |
| `adaptive` | Measured checkpoint cost and bounded superstep count | Original |
| `rebalance` | Disabled | Selects a strategy on the loaded graph |
| `full` | Adaptive | Selects a strategy on the loaded graph |
| `sketch` | Disabled | Estimates candidates and validates at most one repartition |
| `sketch-full` | Adaptive | Estimates candidates and validates at most one repartition |

All modes use the same GraphX superstep loop and Spark storage policy. Adaptive mode takes an early sample checkpoint, then compares accumulated superstep time with the measured checkpoint cost divided by the budget. The cap forces a snapshot even if that comparison never triggers. Use `--min-gap`, `--max-depth`, `--budget`, or `--fixed-interval` to tune the policy. The partition search minimizes edge skew times vertex replication across the original layout, EdgePartition2D, RandomVertexCut, and EdgePartition1D.

The sketch planner computes exact candidate edge counts and estimates distinct endpoints per candidate partition using mergeable HyperLogLog sketches. The planning pass moves sketches and counts. When a candidate clears the estimated improvement threshold, GraphX builds that candidate and measures its true score. The original layout remains in use unless the measured improvement also clears the threshold, which defaults to 5% and is adjustable with `--min-gain`. [Spark GraphX PartitionStrategy API](https://spark.apache.org/docs/3.5.8/api/scala/org/apache/spark/graphx/PartitionStrategy.html)

Reproduce the sketch planner benchmark on the deliberately uneven New York edge list.

```bash
bash scripts/evaluate.sh --advanced
```

The supplied run includes the [benchmark summary](results/advanced/summary.csv) and [planning shuffle comparison](results/advanced/partition_search_write_mb.png).

`--iters` sets the PageRank iteration count. `--max-iters` caps WCC and SSSP, which otherwise run until labels or distances stop changing. `--source` sets the SSSP starting vertex and defaults to the smallest loaded vertex ID. SSSP uses unit-cost arcs. PageRank uses reset probability 0.15 with no redistribution from sinks.

## Inputs and cluster runs

- `grid:N` builds an N × N bidirectional road-like grid. `rmat:V:E` generates a repeatable skewed graph with V vertices and E directed edges.
- An edge-list path accepts whitespace-separated integer source and destination IDs, with optional trailing columns and comments starting with `#`. Both directions must be supplied when the input is intended to be undirected for PageRank or SSSP. Vertices with no incident edge are absent from this format.
- `dimacs:/path/to/file.gr.gz` accepts DIMACS arc records and uses unit costs. The input file can be plain text or gzip.
- The full paper datasets are World Road Network, Twitter, and UK200705. Use shared edge-list files and a shared checkpoint root. Twitter and UK200705 can be exported as edge lists with the [WebGraph toolkit](https://webgraph.di.unimi.it/) from [Twitter 2010](https://law.di.unimi.it/webdata/twitter-2010/) and [UK 2007-05](https://law.di.unimi.it/webdata/uk-2007-05/). Prepare WRN using the dataset provenance in [the PVLDB study, §4.3](https://arxiv.org/pdf/1806.08082).

```bash
python scripts/run.py \
  --inputs hdfs:///data/wrn hdfs:///data/twitter hdfs:///data/uk-2007-05 \
  --master yarn --memory 8g --executor-memory 16g --parts 256 \
  --max-iters 60000 --timeout 86400 --ckdir hdfs:///user/me/bd40-checkpoints \
  --allow-failures --out out/cluster/results.csv
python scripts/plot.py --input out/cluster/results.csv
```

Size the cluster and partition count for each workload. Run the harness from a client with the cluster's Hadoop configuration. Spark generates separate checkpoint directories for each application. The runner removes temporary local checkpoints after each attempt. Use a dedicated shared checkpoint root for cluster runs.

## Output

- `results.csv` records attempted runs, outcomes, graph sizes, application and process time, sampled peak driver heap, shuffle reads and writes, checkpoint count, maximum uncheckpointed age and output fingerprints. Timed-out attempts retain the count of completed supersteps.
- `partition_search_s` and `partition_search_write_mb` isolate the time and task shuffle writes incurred while scoring and applying partition strategies.
- `results_iterations.csv` records each completed superstep and the time spent writing its checkpoint. Age is the number of completed supersteps since the last materialized checkpoint. It is a proxy for lineage growth.
- `results_partitions.csv` records candidate edge skew and vertex replication, with a `measurement` column for estimated and measured scores. `results.json` records the exact benchmark settings. Spark logs are stored next to the run CSV.
- `summary.csv` reports successful-run medians and the success fraction across all attempts. `failures.csv` counts failure reasons. Charts use successful-run medians for timings and resource use.

The benchmark exits with an error if any attempt fails. Use `--allow-failures` for deliberate failure experiments. Different successful-mode outputs always cause an error. Pre-generated report suites are stored in `results/grid/`, `results/rmat/`, `results/ny/`, `results/ny_skewed/`, `results/stress_test/`, `results/advanced/`, and `results/advanced_smoke/`. The CSVs and charts originally supplied at the top level of `results/` are prior runs.
