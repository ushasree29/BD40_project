# Reducing Lineage and Shuffle Overheads for Iterative GraphX Algorithms

**Likitha T (CH.SC.U4AIE24075) and D Usha Sree (CH.SC.U4AIE24013)**

22AIE312 Big Data Case Study, BD-40 final report

## Abstract

Adaptive checkpointing bounded the active RDD lineage and completed a 159-superstep GraphX stress trial in 25.23 s. The baseline timed out at 65 s. The partition search reduced edge imbalance on deliberately uneven New York inputs and increased total shuffle writes. Both changes were evaluated independently and together against a shared GraphX baseline on a road-like grid, a skewed synthetic graph, and the New York City road network.

## Problem and objectives

Spark records the transformations that produced an RDD so it can reconstruct lost data. Iterative GraphX workloads can accumulate long chains of dependencies as each superstep aggregates messages and updates the preceding graph. Checkpoints replace those dependencies with durable files, at the cost of writing and reading the files. GraphX edge partitions also determine where vertex attributes are replicated and where messages are combined.

Ammar and Özsu observed that GraphX struggled when many iterations were required. Their WCC runs on World Road Network encountered out-of-memory errors or exceeded the study's time limit. They also reported uneven partition placement. This project tests checkpoint cadence and edge placement under a shared algorithm implementation. [Ammar and Özsu, Experimental Analysis of Distributed Graph Systems, PVLDB 11(10), 2018, §5.6](https://arxiv.org/pdf/1806.08082)

## Experimental modes

| Mode | Checkpoint policy | Edge layout |
| --- | --- | --- |
| Baseline | Disabled | Original placement |
| Fixed | Every five supersteps | Original placement |
| Adaptive | Cost and age based | Original placement |
| Rebalance | Disabled | Lowest measured partition score |
| Full | Cost and age based | Lowest measured partition score |

Every mode uses GraphX's message aggregation and vertex joins with the same memory-and-disk storage policy. Mode differences come from checkpointing and the partition search. The latter selects a layout once before the iterative loop.

<!-- pagebreak -->

## Implementation and experimental design

### Checkpoint policy

Baseline retains the RDD lineage throughout the run. Fixed mode requests a checkpoint at every fifth superstep. Adaptive mode first samples the time needed to snapshot the materialized state after three supersteps. It then snapshots when the accumulated iteration time since the last checkpoint reaches the smoothed snapshot cost divided by 0.2, with a minimum gap of three supersteps and a forced checkpoint at a gap of 15. The budget scales the amount of work the policy is willing to leave uncheckpointed. The application verifies that Spark materialized both vertex and edge checkpoints before resetting the age counter. A terminal superstep needs no subsequent snapshot.

### Partition selection

The search measures skew as the largest edge partition divided by the mean partition size. It measures replication as the sum of distinct endpoint counts across partitions divided by the number of vertices. It minimizes the product of these quantities across the original layout, EdgePartition2D, RandomVertexCut, and EdgePartition1D. The score estimates balance and replication at the partition level. [Spark 3.5.8 GraphX Programming Guide](https://spark.apache.org/docs/3.5.8/graphx-programming-guide.html)

### Workloads and measurements

The 16 × 16 bidirectional grid has 256 vertices and 960 directed arcs. WCC propagates the minimum label in either direction. SSSP propagates unit-cost distances along directed edges from vertex 0. Both stop when a superstep makes no changes. The skewed R-MAT-style graph uses 2,048 vertices, 16,000 directed arcs and 20 PageRank iterations. The New York experiment runs 10 PageRank iterations on 264,346 vertices and 730,100 arcs from the KONECT edition of DIMACS9-NY. PageRank uses a reset probability of 0.15. [KONECT New York City network](https://konect.unamur.be/networks/dimacs9-NY/)

The main matrix uses Spark 3.5.8 and Java 17 on Ubuntu under WSL2, with four local worker threads, four requested partitions, and a 2 GiB JVM heap limit. The host has an AMD Ryzen 7 7730U and 16 GB of RAM. Each mode runs twice in a fresh Spark process, with mode order rotated for the second repeat. Successful-mode output fingerprints are compared per workload. The harness records elapsed time per iteration, driver JVM heap sampled every 20 ms, aggregate Spark shuffle reads and writes, the longest completed uncheckpointed span, and the fraction of attempts completed. Setup and partition search count toward application time and total shuffle.

<!-- pagebreak -->

## Road-grid results

All 20 grid runs completed, with 31 supersteps per run. Every mode returned one weak component and found all 256 vertices reachable from the SSSP source. The five WCC modes produced matching fingerprints, as did the five SSSP modes.

### WCC medians

| Mode | Total (s) | Iter. (s) | Heap (MiB) | Write (MiB) | Max. age |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 6.27 | 0.135 | 377 | 0.224 | 31 |
| Fixed | 7.00 | 0.160 | 253 | 0.247 | 4 |
| Adaptive | 9.22 | 0.207 | 353 | 0.232 | 14 |
| Rebalance | 6.55 | 0.135 | 624 | 0.263 | 31 |
| Full | 6.88 | 0.141 | 422 | 0.271 | 14 |

Adaptive mode took two checkpoints per grid run, compared with six for fixed mode. The longest uncheckpointed span fell from 31 to 14 supersteps. The adaptive WCC median was slower than baseline, while the adaptive SSSP median fell from 8.81 s to 6.67 s. Fixed checkpointing had the lowest median sampled heap in both workloads. With two repeats, short-run timing and heap differences can be sensitive to process and garbage-collection variability.

![Figure 1. Longest uncheckpointed span on the grid. Each bar is the median of two runs.](results/grid/max_lineage_age.png)

<!-- pagebreak -->

## PageRank results

All ten runs on the R-MAT-style input completed. Adaptive checkpointing reduced the longest uncheckpointed span from 20 to 14 supersteps and recorded essentially the same shuffle write volume as baseline, 4.47 versus 4.46 MiB. The adaptive median application time was 5.62 s, compared with 5.30 s for baseline.

On the R-MAT-style input, EdgePartition2D lowered the replication estimate from 3.63 to 2.62 but raised skew from 1.00 to 1.79. That gave the original layout the better score. The rebalance mode retained it and still incurred the cost of evaluating all candidates. Rebalance wrote 4.90 MiB and ran in a median of 6.53 s.

### New York road network

All ten New York runs completed and their PageRank fingerprints agreed. The original edge placement had a skew of 1.12 and a replication factor of 1.04. The partition search kept it, while the shuffle writes from evaluating alternatives added about 19 MiB. Adaptive mode alone recorded a median of 11.03 s and reduced the maximum uncheckpointed age from ten supersteps to seven.

| Mode | Total (s) | Iter. (s) | Heap (MiB) | Write (MiB) | Max. age |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 11.52 | 0.773 | 1,094 | 83.30 | 10 |
| Fixed | 16.55 | 1.084 | 1,055 | 83.30 | 5 |
| Adaptive | 11.03 | 0.721 | 1,016 | 83.30 | 7 |
| Rebalance | 13.20 | 0.584 | 1,104 | 102.33 | 10 |
| Full | 13.58 | 0.604 | 1,106 | 102.33 | 7 |

### Deliberately uneven New York partitions

The same New York edges were divided among four gzip files, with 85% of the edges in one file and 5% in each of the others. Spark reads each compressed file as a single input split. The search selected EdgePartition1D. The skew ratio dropped from 3.40 to 1.001, and replication increased from 1.03 to 2.84. PageRank agreed across the ordinary and uneven layouts.

The median iteration time dropped from 0.981 s to 0.822 s. Total application time increased from 14.14 s to 17.50 s, and total shuffle writes increased from 83.67 MiB to 146.97 MiB. Evaluating and applying the partition strategy cost more than the iteration savings over ten supersteps.

<!-- pagebreak -->

## Completion under a deadline

The stress trial runs WCC on an 80 × 80 bidirectional grid, with 6,400 vertices and 25,280 arcs. Both modes use two local worker threads, four requested partitions, a 768 MiB driver heap limit and a 65 s process deadline. The graph's corner-to-corner distance is 158 edges. WCC therefore needs 159 supersteps, including the final check for unchanged labels.

| Mode | Supersteps | Process wall (s) | Outcome |
| --- | ---: | ---: | --- |
| Baseline | 141 | 65.14 | Timeout |
| Adaptive | 159 | 25.23 | Completed |

Adaptive checkpointing found one weak component, wrote 13 checkpoints and kept the longest uncheckpointed age at 14 supersteps. Its mean iteration time was 0.113 s and its sampled peak driver heap was 185 MiB. The timed-out baseline contributed one failed attempt and 141 completed iteration records. Success rates were 0/1 for baseline and 1/1 for adaptive, under this local deadline.

## Scope and interpretation

Checkpointing bounded the observed uncheckpointed span. The shorter cadence of fixed mode used more snapshot jobs. The adaptive policy trades checkpoint I/O against how much work remains dependent on earlier supersteps. The partition search pays an up-front shuffle cost that needs to be weighed against the number of iterations and the skew of the starting layout.

Each local matrix cell has two timing observations. The stress trial has one per mode. Peak heap covers the driver JVM, and Spark task shuffle counters describe data moved across partitions on the local machine. The age metric counts supersteps since a materialized checkpoint. Cluster-wide memory, network traffic and failure frequency at the paper's scale require a distributed evaluation.

The full WRN, Twitter and UK200705 experiments require a suitable Spark cluster and staged edge lists. The published datasets include approximately 717 million WRN edges, 1.46 billion Twitter edges and 3.7 billion UK200705 edges. The evaluation here uses local graphs and the DIMACS9 New York subset. The cluster command and dataset links are in the project README. [Ammar and Özsu, §§4.1–4.3](https://arxiv.org/pdf/1806.08082)

## Reproduction

From the project root in Linux or WSL, install the pinned Spark dependency from `requirements.txt` and run `bash scripts/evaluate.sh`. Per-attempt CSVs, iteration traces, partition scores, summaries and charts are in `results/`. The harness records timeouts and unconverged iteration caps as failed attempts.

<!-- pagebreak -->

## Extension: sketch-based partition planning

The exhaustive planner shuffles edges to materialize each candidate before scoring it. The new planner uses GraphX's partition functions to calculate where each edge would go during one scan. It counts edges exactly and estimates distinct endpoints with a 1,024-register HyperLogLog sketch for each candidate partition. Workers merge the summaries by candidate and partition. Layout scoring uses the same skew × replication objective as the original planner. [Flajolet et al., HyperLogLog cardinality estimation](https://dmtcs.episciences.org/articles/3545)

The planner shortlists only the best candidate when its estimated improvement over the current layout exceeds the configured threshold. The default threshold is 5%. GraphX then materializes that candidate and measures both layouts exactly. A candidate must also clear the threshold on measured scores. The estimated ranking can miss a better layout, particularly when candidate scores are close. The verification step protects the selected layout against a measured score regression.

`sketch` uses the new planner on its own. `sketch-full` combines it with adaptive checkpointing. Both retain the existing algorithm loop. The benchmark records the planner's elapsed time and shuffle writes independently of the whole run. Its partition CSV distinguishes forecasts from measured scores.

### Comparison on the uneven New York input

Six fresh Spark processes ran 10 PageRank iterations, with two runs per mode and matching output fingerprints. Both planners selected EdgePartition1D. The sketch estimated its replication factor at 2.806, compared with the measured 2.836. Both obtained the same exact skew of 1.001.

| Mode | Planning (s) | Planning write (MiB) | Total (s) | Total write (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 0.00 | 0.00 | 20.56 | 83.67 |
| Exhaustive | 5.03 | 22.61 | 18.32 | 146.97 |
| Sketch | 3.64 | 9.69 | 21.41 | 134.05 |

The sketch planner cut planning shuffle writes by 57% and total shuffle writes by 9% relative to exhaustive search. Its planning time was lower and its median total runtime was higher in this trial. Two repetitions show the transfer reduction on this input and leave the overall runtime effect uncertain. Reproduce the comparison with `bash scripts/evaluate.sh --advanced`. The run data and plots are in `results/advanced/`.

## Repository

Repository URL: [https://github.com/ushasree29/BD40_project](https://github.com/ushasree29/BD40_project)

Project commit SHA: [f771c143af7f8910687d24d8077ee7c8bfc41208](https://github.com/ushasree29/BD40_project/commit/f771c143af7f8910687d24d8077ee7c8bfc41208)

Visibility: Private repository under `ushasree29` (`main` branch).
