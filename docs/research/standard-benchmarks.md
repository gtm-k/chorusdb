# Standard benchmarks to run before a public MVP release

Research date: 2026-12-19/20. Scope: which recognised analytics benchmarks fit a data-serving layer that sits in front of an unmodified engine (DuckDB, Polars), and how to run and word them.

> **Note added 2026-12-20.** The two workloads these notes recommend were
> run, and they are published under names of this project's own,
> **Orders-22** and **Retail-99**
> ([BENCHMARKS.md](../BENCHMARKS.md), section 6). These notes are about
> the TPC's benchmarks themselves and are kept as they were written.

## How to read these notes

Every fact carries one of these tags:

- **[C]** confirmed from the source at the URL given (page or file opened in this session).
- **[H]** confirmed by a HEAD request in this session (`curl -sI -L --max-time 20`), status and Content-Length recorded.
- **[M]** measured locally in this session on the 4-core / 15 GB machine (method stated). Not a published figure.
- **[S]** taken from a web-search result summary; the primary page was not opened.
- **[R]** from memory, not checked in this session.
- **[A]** my own arithmetic or reasoning from the facts above. Not a sourced fact.

Versions current on 2026-12-20: DuckDB 2.0.1 and Polars 2.2.0 (what `pip install duckdb polars` gave) [M]; `tpchgen-cli` 4.0.0 [M]. DuckDB's "stable" docs redirect to `/docs/2.0/` [C].

---

## Question 1. Benchmarks the engines themselves use and publish

### 1.1 TPC-H

**What it is.** Decision-support benchmark: 8 tables, 22 ad-hoc queries, 2 refresh functions (RF1 insert, RF2 delete). Current spec: revision 3.0.1. [C] https://www.tpc.org/TPC_Documents_Current_Versions/pdf/TPC-H_v3.0.1.pdf (listed as current at https://www.tpc.org/tpc_documents_current_versions/current_specifications5.asp)

**Rows at SF 1** (spec Table 3) [C]: supplier 10,000; part 200,000; partsupp 800,000; customer 150,000; orders 1,500,000; lineitem 6,001,215; nation 25; region 5; total 8,661,245 rows, about 956 MB of "typical" table data.

**Scale factors** (Clause 4.1.3.1) [C]: only 1, 10, 30, 100, 300, 1000, 3000, 10000, 30000, 100000. The spec says SF 3 "is not permitted" for a result. Lineitem rows (Table 4): SF 10 = 59,986,052; SF 30 = 179,998,372; SF 100 = 600,037,902.

**Tests and metrics** (Clause 5) [C]:
- Power test: one stream runs RF1, the 22 queries, RF2. `Power@Size = 3600 × SF / geomean(22 query times and 2 refresh times)`.
- Throughput test: S query streams in parallel, each running the 22 queries serially in a prescribed order (Appendix A), plus one refresh stream. `Throughput@Size = (S × 22 × 3600) / Ts × SF`.
- Primary metric `QphH@Size = sqrt(Power × Throughput)`; also price/performance and availability date.
- Clause 5.3.4.2: "it is not allowed to execute more than S query streams and report only the S best ones."
- Clause 5.4.5.1: results at different scale factors must not be compared; the spec prescribes the sentence "The TPC believes that comparisons of TPC-H results measured against different database sizes are misleading and discourages such comparisons".

**Minimum number of query streams** (Table 11, Clause 5.3.4) [C]:

| SF | 1 | 10 | 30 | 100 | 300 | 1000 | 3000 | 10000 | 30000 | 100000 |
|---|---|---|---|---|---|---|---|---|---|---|
| S (minimum) | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 | 11 |

Clause 5.4.5.2: results are comparable "regardless of the number of query streams used" at the same SF. So the stream count is a floor, not a fixed value.

**Where the official query texts live.** Spec Clause 2.4 (query definitions with substitution parameters) [C], and the templates inside TPC-H Tools v3.0.1, which need a download request form: https://www.tpc.org/TPC_Documents_Current_Versions/download_programs/tools-download-request5.asp?bm_type=TPC-H&bm_vers=3.0.1&mode=CURRENT-ONLY [C for the link; directory layout `dbgen/queries/*.sql` is R].

**Licence and terms.**
- TPC EULA v2.2.0, clause 4.c [C] https://www.tpc.org/TPC_Documents_Current_Versions/txt/EULA_v2.2.0.txt : "You may not publicly disclose any performance results produced while using the Software except ... (1) as part of a TPC Benchmark Result ... (2) as part of an academic or research effort that does not imply or state a marketing position (3) any other use of the Software, provided that any performance results must be clearly identified as not being comparable to TPC Benchmark Results unless specifically authorized by TPC."
- Whether that EULA reaches results produced with re-implementations (DuckDB's bundled generator, the Rust `tpcgen-rs`) was not determined. pola-rs/polars-benchmark states that some of its files are under the TPC EULA [C] https://github.com/pola-rs/polars-benchmark (README).

**Fair-use wording for unaudited results.** Source: TPC Policies v6.20 (November 2024) [C] https://www.tpc.org/TPC_Documents_Current_Versions/pdf/Policies_v6.20.0.pdf

- §0.2.36: a "Non-TPC Benchmark Standard" is "A derived implementation of a TPC Benchmark Standard that does not maintain all the requirements of the TPC Benchmark Standard from which it is derived."
- §8.1.4 (verbatim): "If a party wishes to use the TPC Benchmark Standard name in public material to describe work that is derived from TPC material, the prefix “Derived from” must appear before all instances of the TPC Benchmark Standard name, e.g. “Derived from TPC-DS Query 82”. The derived work must be a subset or clearly be different from the TPC Benchmark Standard. If the derived work is judged to be too similar to the TPC Benchmark Standard, it will be subject to the TPC Fair Use rules (Policies § 8.2) For this reason, parties wishing to use the TPC Benchmark Standard name in relation to derived work must secure the TPC’s written permission. The use of any Primary Metric or Optional Metric of a TPC Benchmark Standard in a work that is derived from TPC material is not allowed."
- §8.1.5 (verbatim, the required disclaimer): "All work derived from TPC Benchmark Standards must have the following disclaimer: This workload is derived from the <TPC Benchmark Standard name> Benchmark and is not comparable to published <TPC Benchmark Standard name> Benchmark results, as this implementation does not comply with all requirements of the <TPC Benchmark Standard name> Benchmark."
- §8.3: "It is permissible to create a non-TPC Benchmark Standard." 8.3.2: "All deviations from the TPC Benchmark Standard in question must be explicitly noted." 8.3.3: "Results based on a non-TPC Benchmark must be clearly identified as not being comparable to an official TPC Benchmark Result."
- §8.2.1.1–8.2.1.3: claims must be truthful, carry enough context to be unambiguous, and be verifiable from public information.

TPC "Fair Use Quick Reference" v1.0.0 (2019-06-05) [C] https://www.tpc.org/TPC_Documents_Current_Versions/pdf/Fair_Use_Quick_Reference_v1.0.0.pdf gives an older form of the disclaimer and practical guidance:
- "“The <name of derived work> is derived from the <TPC Benchmark name> and as such is not comparable to published <TPC Benchmark name> results, as the <name of derived work> results do not comply with the <TPC Benchmark name> Specification.”" (This is the form Polars uses.)
- The disclaimer "needs to be present wherever derived results are presented ... an introductory paragraph of a blog post, or as a footnote on any chart or graph displaying performance data."
- "instead of the title “Performance of TPC-DS Query 14” use “Performance of Query derived from TPC-DS Query 14”."
- "The use of any Primary Metric or Optional Metric of a TPC Benchmark is not allowed."
- "there should be sufficient disclosure of the environment(s) being tested, such that a reader can make a fair comparison."
- "All deviations from the requirements of a TPC Specification should be noted."
- "Any comparison between official TPC Results with non-TPC workloads is prohibited."

Point for the owner [A]: §8.1.4 literally says written permission is needed to use the TPC benchmark name for derived work. Polars avoids the name by calling its workload "PDS-H" and attaching the disclaimer. DuckDB's own pages use the name with a "do not constitute official TPC ... results" note. Which route to take is a decision for the owner, not something these notes settle.

**How DuckDB words it** [C] https://raw.githubusercontent.com/duckdb/duckdb-web/refs/heads/main/docs/2.0/guides/performance/benchmarks.md : "Note that the benchmark results presented in this guide do not constitute official TPC or LDBC benchmark results. Instead, they merely use the datasets of and some queries provided by the TPC-H and the LDBC BI benchmark frameworks, and omit other parts of the workloads such as updates."

### 1.2 TPC-DS

- Current spec: v4.0.0 [C] https://www.tpc.org/TPC_Documents_Current_Versions/pdf/TPC-DS_v4.0.0.pdf
- Schema: 7 fact tables and 17 dimension tables (24 tables), three sales channels [C]. 99 queries; a query stream "consists of the 99 queries" (Clause 7.1.4) [C].
- Scale factors for a result (Clause 3.1.2): 1TB, 3TB, 10TB, 30TB, 100TB only (SF 1000 to 100000). "The 1GB entries are used solely for the qualification database." So no official result exists below 1 TB; anything at SF 1 or 10 is by definition derived work. [C]
- Sample SF 1 row counts (Table 3-2) [C]: catalog_sales 1,441,548; catalog_returns 144,067; inventory 11,745,000; customer 100,000; item 18,000; date_dim 73,049.
- Tests: load, power test (1 stream), throughput test 1, data maintenance 1, throughput test 2, data maintenance 2. Clause 7.4.6.9: "The value of Sq is any even number larger than or equal to 4." The same Sq for both throughput tests. No per-SF table (unlike TPC-H). Metric QphDS@SF with Q = Sq × 99. [C]
- Tools: TPC-DS Tools v4.0.0 behind the same request form [C]. Same EULA and Policies as TPC-H.

### 1.3 How DuckDB generates and runs them

TPC-H extension [C] https://duckdb.org/docs/2.0/core_extensions/tpch.html (markdown: https://raw.githubusercontent.com/duckdb/duckdb-web/refs/heads/main/docs/2.0/core_extensions/tpch.md)
- `INSTALL AND LOAD tpch;` (autoloaded on first use in most builds).
- `CALL dbgen(sf = 1);` Parameters: `catalog`, `children` (number of partitions), `overwrite` (not used), `sf` (DOUBLE), `step` (partition index 0..children-1), `suffix`. `CALL dbgen(sf = 0);` creates the schema only. "Calling dbgen does not clean up existing TPC-H tables."
- `PRAGMA tpch(4);` runs query 4. `FROM tpch_queries();` returns `query_nr`, `query` (22 rows; count checked [M]). `FROM tpch_answers();` returns expected answers for SF 0.01, 0.1 and 1.
- Warning on the page: "the TPC-H databases generated by the `tpch` extension have small differences from the official TPC-H specification. To obtain fully TPC-compliant datasets, use the `tpchgen-cli` project."
- Limitation: "runs a fixed TPC-H query with pre-defined bind parameters ... It is not possible to change the query parameters".
- "To run the full TPC-H workload with DuckDB, use the standalone DuckDB TPC-H implementation project" https://github.com/duckdb/duckdb-tpch [C]. Its `benchmark.py` runs a power test and a throughput test with the Table 11 stream counts (`{1: 2, 10: 3, 20: 3, 30: 4, 100: 5, ...}`) and computes the power, throughput and composite figures [C] https://raw.githubusercontent.com/duckdb/duckdb-tpch/main/benchmark.py . Requirements pin `duckdb==2.0.1` and `tpchgen-cli`.
- Query files in the DuckDB repository: `extension/tpch/dbgen/queries/q01.sql` … `q22.sql`; answers `extension/tpch/dbgen/answers/sf1/q01.csv` … [C] e.g. https://raw.githubusercontent.com/duckdb/duckdb/main/extension/tpch/dbgen/queries/q01.sql
- Pre-generated DuckDB database files (not Parquet): `https://blobs.duckdb.org/data/tpch-sf1.db` (docs: 250 MB; [H] 200, 260,845,568 bytes), `tpch-sf10.db` (docs: 2.5 GB; [H] 200, 2,675,191,808 bytes), sf3 754 MB, sf30 7.6 GB, sf100 26 GB, sf300 78 GB [C].
- Generator resources, from the 1.4 docs (this table is no longer on the 2.0 page) [C] https://raw.githubusercontent.com/duckdb/duckdb-web/refs/heads/main/docs/1.4/core_extensions/tpch.md : single-step generation with 128 threads: SF 100 → 26 GB database, 17 minutes, 71 GB memory; SF 300 → 78 GB, 51 minutes, 211 GB; SF 1000 → 265 GB, 647 GB memory. Low-memory route: `CALL dbgen(sf = 300, children = 10, step = 0);` … `step = 9`.

TPC-DS extension [C] https://duckdb.org/docs/2.0/core_extensions/tpcds.html
- "In DuckDB 2.0, the dsdgen data generator was updated to match the TPC-DS version 4 tools. As a result, the generated data differs slightly from the data generated by DuckDB 1.x."
- `INSTALL AND LOAD tpcds;` `CALL dsdgen(sf = 1);` Parameters: `catalog`, `keys`, `overwrite` (not used), `schema`, `sf`, `suffix`. `PRAGMA tpcds(8);` `FROM tpcds_queries();` (99 rows; checked [M]). `FROM tpcds_answers();` covers SF 1 and 10 ("in DuckDB 2.0.0 this fails with a Not implemented Error for scale factor 10").
- Query files: `extension/tpcds/dsdgen/queries/01.sql` … `99.sql` [C] https://raw.githubusercontent.com/duckdb/duckdb/main/extension/tpcds/dsdgen/queries/01.sql
- Pre-generated databases (made with DuckDB 1.x): `https://blobs.duckdb.org/data/tpcds-sf10.db` (2.9 GB; [H] 200, 3,071,815,680 bytes), sf30 7.7 GB, sf100 26.6 GB.

Independent generator: `tpcgen-rs` (formerly `tpchgen-rs`), Apache-2.0 [C] https://github.com/datafusion-contrib/tpcgen-rs (README read at https://raw.githubusercontent.com/clflushopt/tpchgen-rs/main/README.md)
- Claims "byte-for-byte identical with the reference generators" and "multi-core and constant memory use".
- `pip install tpcgen-cli`; `tpcgen-cli tpch parquet -s 1 --output-dir /tmp/tpch`; `tpcgen-cli tpcds parquet -s 1 --output-dir /tmp/tpcds`. The older `tpchgen-cli` package (TPC-H only) is "kept for backwards compatibility": `tpchgen-cli parquet -s 10 --output-dir sf10`. Options: `--parts N --part i`, `--compression 'ZSTD(1)'`, `--row-group-bytes` (default 7 MiB) [M from `--help`].
- Its README example: SF 10 Parquet = "3.6GB, 8 files, 60M lineitem rows"; SF 1000 lineitem alone = 220 GB [C].
- This is the generator Polars' benchmark and DuckDB's standalone TPC-H project now use [C].

**Measured sizes and memory** [M]. Machine: 4 cores, 15 GB RAM. DuckDB 2.0.1 Python, `threads=4`, default `memory_limit`, export by `COPY tbl TO 'x.parquet' (FORMAT parquet)` (Snappy; lineitem at SF 1 has 49 row groups of up to 122,880 rows). `tpchgen-cli` 4.0.0 with defaults (Snappy; lineitem at SF 1 has 53 row groups).

| Data set | Total Parquet bytes | Largest file | Peak memory to generate | Time |
|---|---|---|---|---|
| derived-from-TPC-H SF 1, DuckDB `dbgen` | 323,362,371 | lineitem 205,482,956 | 2,113 MiB (in-memory DB + export) | 3.9 s |
| same, re-written with `COMPRESSION zstd` | 227,183,937 | | | |
| derived-from-TPC-H SF 1, `tpchgen-cli` | 361,721,488 | lineitem 231,672,087 | 437 MiB | 3.0 s |
| derived-from-TPC-H SF 10, DuckDB `dbgen`, in-memory DB | 3,419,046,210 | lineitem 2,206,305,666 | **10,596 MiB** | 46 s |
| same, file-backed DB (2,826,711,040-byte `.duckdb`) | 3,419,044,539 | | **6,144 MiB** | 73 s |
| derived-from-TPC-H SF 10, `tpchgen-cli` | 3,915,437,487 | lineitem 2,546,773,083 | **476 MiB** | 19.7 s |
| derived-from-TPC-DS SF 1, DuckDB `dsdgen` (24 files) | 388,222,873 | store_sales 137,764,704 | 2,119 MiB | 7.6 s |
| derived-from-TPC-DS SF 10, DuckDB `dsdgen`, file-backed | 4,144,875,635 | store_sales 1,428,799,746 | 4,821 MiB | 76 s |

- SF 100 was not generated. Extrapolating ×10 from SF 10 gives about 34 GB (DuckDB writer, Snappy) or about 39 GB (`tpchgen-cli`, Snappy), roughly 24 GB with zstd [A]. DuckDB's own database file at SF 100 is 26 GB [C].
- So: generating SF 10 with DuckDB needs about 6–11 GB of RAM in one step on this machine; `tpchgen-cli` needs under 0.5 GB [M].
- Checked [M]: all 22 queries (`PRAGMA tpch(n)`) run over `CREATE VIEW <table> AS SELECT * FROM read_parquet(...)` for both generators' files; all 99 `PRAGMA tpcds(n)` run over Parquet views at SF 1 (5.9 s total, local, warm).
- Per-client memory for the 22 queries over local Parquet [M]: SF 1 with `memory_limit='500MB'`, 1 thread: 22/22 pass, 3.9 s, peak RSS 247 MiB. SF 10 with `memory_limit='1GB'`, 1 thread: 22/22 pass, 39 s, peak RSS 815 MiB. SF 10 with `2GB`, 4 threads: 13.0 s, 876 MiB.

### 1.4 ClickBench (ClickHouse)

Source for everything in this section unless noted: the README [C] https://raw.githubusercontent.com/ClickHouse/ClickBench/main/README.md ; results site https://benchmark.clickhouse.com/

**What it measures.** "typical workload in the following areas: clickstream and traffic analysis, web analytics, machine-generated data, structured logs, and events data." One flat table, 43 queries.

**Dataset `hits`.** "exactly 99'997'497 records"; 105 columns (counted in the `clickhouse-datalake/create.sql` table definition [C] https://raw.githubusercontent.com/ClickHouse/ClickBench/main/clickhouse-datalake/create.sql). Origin: "actual traffic recording of one of the world's largest web analytics platforms", "anonymized while keeping all the essential distributions"; 1/50th of one week of pageviews, published in 2019 after obfuscation. "The datasets are intentionally "dirty", e.g. the Parquet files have no proper logical data types and no bloom filter indexes."

**Downloads** (exact URLs from the README):
- `https://datasets.clickhouse.com/hits_compatible/hits.parquet` — single file. [H] 200, Content-Length 14,779,976,446, `accept-ranges: bytes`.
- `https://datasets.clickhouse.com/hits_compatible/athena/hits.parquet` — same file in its own directory. [H] 200, 14,779,976,446.
- `https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{0..99}.parquet` — 100 files. [H] `hits_0.parquet` 200, 122,446,530 bytes; `hits_99.parquet` 200, 160,289,383 bytes; both `accept-ranges: bytes`. All 100 were HEAD-checked: all 200; total **14,737,666,736 bytes** (13.73 GiB); smallest 33,680,419, largest 362,954,325. This total equals the `data_size` in the published DuckDB result file [C].
- Cumulative size of the first N files [H]: first 5 = 861,443,392; first 10 = 1,486,924,682; first 20 = 2,711,471,866; first 25 = 3,148,357,652; first 50 = 6,658,662,094. Rows per file were not checked (HEAD only).
- The same objects straight from S3, as the object-store entries read them: `https://clickhouse-public-datasets.s3.eu-central-1.amazonaws.com/hits_compatible/hits.parquet` [H] 200, 14,779,976,446, `Server: AmazonS3`; `.../hits_compatible/athena_partitioned/hits_0.parquet` [H] 200, 122,446,530. A byte-for-byte mirror exists in bucket `clickhouse-public-datasets--us-east-1` [C] https://raw.githubusercontent.com/ClickHouse/ClickBench/main/lib/dataset-bucket.sh
- Also `hits.csv.gz` ([H] 200, 16,608,960,810), `hits.tsv.gz`, `hits.json.gz`.

**Rules.**
- "Each of the 43 queries is run three times."
- Hot run: "the second and third run of each query"; the summary uses "the smaller of the 2nd and 3rd runtime ... if both runs are successful, or null".
- Cold run: the first run. *True cold*: OS page cache and database caches cleared, and "it is _required_ to restart the database before the first run of each query"; engines that start a new process per query satisfy the restart implicitly, but "It is still needed to clear the page cache before each first query". *Lukewarm*: only the page cache is cleared; such entries "_must_ set tag "no-cold"".
- Startup time is measured separately (median of three cold starts) and added to cold runs by the website.
- Caching: "Query result caches should be disabled. Caching source data (e.g. buffer pools) is fine."
- Output must not be suppressed (end-to-end time including returning results).
- Failed queries are recorded as `null`, not dropped.
- Result format: 43 lines of `[1.234, 5.678, 9.012],` (seconds), plus `Load time:` and `Data size:` lines.
- Load time: seconds to load the data; "Load time can be zero for stateless query engines like `clickhouse-local` or `Amazon Athena`." The published DuckDB Parquet results have `"load_time": 0` and `data_size` = the Parquet bytes [C].
- Standard machine: "By default, all tests are run on c6a.4xlarge VM in AWS with 500 GB gp2." Later additions: c6a.2xlarge, c6a.metal, c8g.4xlarge, c6a.xlarge, c7a.metal-48xl, c6a.large, c8g.metal-48xl, t3a.small. Ubuntu 24.04 or newer.
- Tuning: "It's better to use the default settings and avoid fine-tuning ... Fine-tuning and optimization for the benchmark are not recommended but allowed", reported as a separate "-tuned" entry.
- Summary score: per query, ratio to the best system with a 10 ms shift, `(10ms + query_time) / (10ms + baseline_query_time)`; missing results get a penalty; geometric mean over the 43 queries. "Combined" = weighted geometric mean: load time 10%, data size 10%, cold 20%, hot 60%.
- Stated limitation: "The benchmark runs its queries one after another and does not test workloads with concurrent queries".

**DuckDB-on-Parquet entry.** Directory `duckdb-parquet/` (single file) and `duckdb-parquet-partitioned/` (100 files) [C].
- The 43 queries: `duckdb-parquet/queries.sql` (43 lines; the partitioned entry's file has the same size) https://raw.githubusercontent.com/ClickHouse/ClickBench/main/duckdb-parquet/queries.sql
- `duckdb-parquet/create.sql`, verbatim:
  ```sql
  CREATE VIEW hits AS
  SELECT *
      REPLACE (make_date(EventDate) AS EventDate)
  FROM read_parquet('hits.parquet', binary_as_string=True);

  CREATE MACRO toDateTime(t) AS epoch_ms(t * 1000);
  ```
  The partitioned entry differs only in `read_parquet('hits_*.parquet', binary_as_string=True)`.
- `load`: `duckdb -no-agent hits.db -f create.sql` (stores only the view). `query`: a fresh `duckdb` process per query with `-c "SET parquet_metadata_cache=true" -c ".timer on"`, time taken from the "Run Time" line. `-no-agent` is there because the 2.0 CLI changes its output when it detects an AI coding agent in the environment [C] https://raw.githubusercontent.com/ClickHouse/ClickBench/main/duckdb-parquet/query
- Tags: `stateless`, `embedded`; system names "DuckDB (Parquet, single)" and "DuckDB (Parquet, partitioned)".
- A plain HTTP server has no directory listing, so a glob will not work there. DuckDB's own benchmark loader uses a list instead [C] https://raw.githubusercontent.com/duckdb/duckdb/main/benchmark/clickbench/queries/load.sql : `read_parquet([format('https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet', x) for x in range(0, 100)], binary_as_string=True)`.

**Polars entry.** `polars/` = "Polars (Parquet)": `polars/server.py` builds `pl.scan_parquet("hits.parquet")` with the streaming engine; `polars/queries.sql` holds 43 Python expressions, one per line (not SQL) [C] https://raw.githubusercontent.com/ClickHouse/ClickBench/main/polars/server.py

**Published reference numbers, run dated 2026-12-12** [C] `https://raw.githubusercontent.com/ClickHouse/ClickBench/main/<entry>/results/20261212/<machine>.json` (sums over the 43 queries computed here [A]; no nulls in any of these):

| Entry | Machine | Sum of cold runs | Sum of hot runs |
|---|---|---|---|
| DuckDB (Parquet, partitioned) — local disk | c6a.xlarge | 161.3 s | 103.4 s |
| DuckDB (data lake, partitioned) — read from S3 | c6a.xlarge | 158.0 s | 152.6 s |
| DuckDB (Parquet, partitioned) | c6a.4xlarge | 124.1 s | 31.5 s |
| DuckDB (data lake, partitioned) | c6a.4xlarge | 67.2 s | 62.3 s |
| DuckDB (Parquet, single) | c6a.4xlarge | 123.3 s | 33.1 s |
| DuckDB (data lake, single) | c6a.4xlarge | 56.8 s | 52.6 s |
| DuckDB (Parquet, partitioned) | c6a.large | 285.8 s | 248.9 s |
| DuckDB (Parquet, partitioned) | t3a.small | 505.1 s | not summed |

Machine sizes: c6a.4xlarge has 32 GB [C, issue #946]; c6a.xlarge = 4 vCPU / 8 GiB, c6a.large = 2 vCPU / 4 GiB, t3a.small = 2 vCPU / 2 GiB [R]. Reading [A]: all 43 queries complete on machines smaller than the 4-core / 15 GB one. With data read from S3, hot is almost as slow as cold, because a new process per query re-reads over the network.

**Licence.** The repository's `LICENSE` file is "Creative Commons Attribution-NonCommercial-ShareAlike 4.0 International" [C] https://raw.githubusercontent.com/ClickHouse/ClickBench/main/LICENSE . No separate licence statement for the `hits` dataset was found in the README or on the ClickHouse dataset page https://clickhouse.com/docs/getting-started/example-datasets/metrica [C: no statement present]. The NonCommercial term is something the owner should look at before using the queries or scripts in commercial material; this was not resolved here.

### 1.5 H2O.ai db-benchmark (maintained by DuckDB Labs)

- Repository [C] https://github.com/duckdblabs/db-benchmark ("Forked from h2oai/db-benchmark"); report https://duckdblabs.github.io/db-benchmark/ ("Report was generated on: 2026-11-25"; "In 2023, DuckDB Labs decided to start maintaining the benchmark"). Licence: Mozilla Public License 2.0 [C].
- Tasks: `groupby`, `join` (and `groupby2014`). 10 groupby questions (5 basic, 5 advanced; e.g. "sum v1 by id1", "regression v1 v2 by id2 id4") and 5 join questions [C] https://raw.githubusercontent.com/duckdblabs/db-benchmark/main/_benchplot/benchplot-dict.R
- Data sizes: 0.5 GB, 5 GB, 50 GB = 1e7, 1e8, 1e9 rows. Groupby table: 9 columns (id1–id6, v1–v3). File names `G1_<rows>_<K>_<NA%>_<sorted>.csv`, e.g. `G1_1e7_1e2_0_0.csv`; join `J1_1e7_NA_0_0` plus small/medium/big right-hand tables [C] `_data/groupby-datagen.R`, `_data/join-datagen.R`.
- Generation: R scripts with `data.table`, `set.seed(108)`: `Rscript _data/groupby-datagen.R 1e7 1e2 0 0` [C].
- Machines: c6id.4xlarge (16 cores / 32 GB) and c6id.metal (128 cores / 250 GB). "Solutions are using in-memory data storage to achieve best timing." [C]
- Non-R generator: `falsa` on PyPI, "Unofficial Rust-based implementation of H2O benchmark dataset generation", v0.0.6 (2025-09-20), `pip install falsa` [C] https://pypi.org/pypi/falsa/json . Unofficial; whether its output is identical to the R scripts was not checked.
- DuckDB's own benchmark runner fetches a hosted copy: `https://blobs.duckdb.org/duckdb-data/G1_1e7_1e2_5_0.csv.gz` [H] 200, 191,134,733 bytes [C] https://raw.githubusercontent.com/duckdb/duckdb/main/benchmark/h2oai/group/queries/load.sql
- Timing convention (each question run twice, both shown) [R].

### 1.6 Polars: PDS-H

- Repository [C] https://github.com/pola-rs/polars-benchmark . README title "Polars Decision Support (PDS) benchmarks". Licence Apache-2.0 plus "certain files in PDS are licensed subject to the accompanying TPC EULA".
- Polars' wording (README, verbatim): "Polars Decision Support (PDS) benchmarks are derived from the TPC-H Benchmarks and as such any results obtained using PDS are not comparable to published TPC-H Benchmark results, as the results obtained from using PDS do not comply with the TPC-H Benchmarks." And: "PDS consists of the same 22 queries as the industry standard benchmark TPC-H, but has modified parts for dataset generation and execution scripts."
- Newer wording (blog, 2026-06-16) [C] https://pola.rs/posts/polars-pyspark-benchmarks/ : "Polars Decision Support (PDS-H) is an open implementation derived from the TPC-H benchmark ... it is not an officially audited or certified TPC-H benchmark. Consequently, PDS-H results are intended for comparative evaluation within PDS-H and are not directly comparable to published TPC-H benchmark results."
- How it is run: `./run.sh`, or `SCALE_FACTOR=10 make run-polars` / `make run-duckdb`. Data comes from `tpchgen-cli ... --format=tbl -s $(SCALE_FACTOR)` then `scripts/prepare_data.py` converts to Parquet. Queries: `queries/polars/q1.py` … `q22.py`, `queries/duckdb/q1.py` … Settings via environment: `RUN_IO_TYPE` in `skip | parquet | feather | csv | duckdb | network`, `RUN_POLARS_STREAMING`, `RUN_POLARS_CLOUD`, etc. [C] Makefile and `settings.py` in the repository.
- There is a remote mode: `io_type = "network"` with `network_base_url = "s3://polars-pdsh-eu-central"`. The DuckDB query helper says "Network io is not setup for DuckDB" [C] https://raw.githubusercontent.com/pola-rs/polars-benchmark/main/settings.py
- Scale factors Polars publishes: SF 10 and SF 100 on c7a.24xlarge (post dated 2025-06-01) [C] https://pola.rs/posts/benchmarks/ ; SF 1000 single node and 32-node distributed reading from S3 ("The benchmark results below include network I/O to and from S3"; each run three times, fastest recorded) [C] https://pola.rs/posts/polars-pyspark-benchmarks/ . Results are shown as per-query bars and a total-time table.
- **PDS-DS**: not found. The repository has no TPC-DS-derived queries, the Polars posts mention only PDS-H, and the NVIDIA cuDF-Polars benchmark page describes only "PDS-H (TPC-H variant)" [C] https://docs.nvidia.com/cudf/latest/cudf_polars/benchmarks/ . A `pdsds` script inside cuDF's experimental benchmarks is something I recall [R] but could not confirm.

### 1.7 Others cited in 2025–2026

- **Star Schema Benchmark (SSB).** O'Neil et al.; a star-schema rework of the TPC-H data with one fact table `lineorder` (6 million rows per SF) and 13 queries in 4 flights. Vendors of real-time OLAP engines (ClickHouse docs, Apache Doris, StarRocks) still publish it, often as a flattened single table at SF 100 or 1000 [S] https://doris.apache.org/docs/benchmark/ssb , https://clickhouse.com/docs/getting-started/example-datasets/star-schema . Recognised and old, but not governed by any body and not used by DuckDB or Polars for their headline numbers. Paper: https://www.cs.umb.edu/~poneil/StarSchemaB.PDF [S].
- **NYC taxi "1.1 billion rides".** One person's long-running series: "The dataset used has 1.1 billion records, 51 columns and is 500 GB in size when in uncompressed CSV format", four queries, fastest time per setup; page last "Updated on Tue 19 March 2024", includes a DuckDB 0.10.0 entry and several ClickHouse entries, no Polars [C] https://tech.marksblogg.com/benchmarks.html . Widely cited, but a personal leaderboard, not a standard.
- **JSONBench (ClickHouse, January 2025).** 1 billion Bluesky events as newline-delimited JSON on a public S3 bucket, run at 1 million / 10 million / 100 million / 1 billion rows; "The full compressed dataset takes 125 Gb of disk space, uncompressed it takes up to 425 Gb" [C] https://github.com/ClickHouse/JSONBench . Five queries [S]. A maintained vendor leaderboard for JSON document analytics; not a fit for Parquet range reads.
- **RTABench (Timescale, March 2025).** Built on the ClickBench framework with a normalised schema: "~171 million events", "1,102 customers, 9,255 products and 10,010,342 orders", "33 queries" including pre-aggregated ones [C] https://github.com/timescale/rtabench . A vendor leaderboard aimed at application-facing real-time analytics; young.
- **"Coffee shop" benchmark.** Started in 2025 as one consultant's Databricks-versus-Snowflake comparison: a generator, `dim_locations`, `dim_products`, `fact_sales` at "500m", "1b" and "5b" order counts, queries `Query_01` to `Query_17` [C] https://github.com/JosueBogran/coffeeshopdatageneratorv2 . ClickHouse forked it and hosts Iceberg tables at `s3://clickhouse-datasets/coffeeshop/...` [C] https://github.com/ClickHouse/coffeeshop-benchmark ; StarRocks published on it [S]. Popular on social media in 2025, a one-off rather than a standard.
- **LakeBench.** A Python framework from Microsoft (`pip install lakebench`) that runs ELTBench, TPC-DS, TPC-H, ClickBench and TPC-DI workloads over Delta tables on Spark variants, Fabric, DuckDB, Polars (partial), Daft (partial) and Sail [C] https://github.com/microsoft/LakeBench . A harness for lakehouse engines, not a benchmark definition of its own (apart from ELTBench). The name is shared by unrelated projects [S].
- **One Billion Row Challenge (1BRC).** A January 2024 programming contest: aggregate one billion `station;temperature` text rows in Java; closed 2024-01-31 [C] https://github.com/gunnarmorling/1brc . A one-off challenge, often imitated in blog posts; not a database benchmark.
- Also seen: DuckDB's performance guide uses TPC-H data and the LDBC Social Network Benchmark BI workload for micro-benchmarks [C] (URL in 1.1).

---

## Question 2. Benchmarks about reaching remote data

### 2.1 Is there a recognised benchmark for engines reading Parquet over HTTP or S3?

**No separate standard was found. The nearest recognised thing is the ClickBench object-store entries**, which run the same 43 queries on the same data with the engine reading Parquet straight from S3:
- `duckdb-datalake/` = "DuckDB (data lake, single)" and `duckdb-datalake-partitioned/` = "DuckDB (data lake, partitioned)". `benchmark.sh` says "Data is read directly from S3, no local download." [C] https://raw.githubusercontent.com/ClickHouse/ClickBench/main/duckdb-datalake/benchmark.sh
- The single-file entry reads over plain HTTPS: `read_parquet('https://clickhouse-public-datasets.s3.eu-central-1.amazonaws.com/hits_compatible/hits.parquet', binary_as_string=True)` after `INSTALL httpfs; LOAD httpfs;`. The partitioned entry uses `s3://clickhouse-public-datasets/hits_compatible/athena_partitioned/hits_*.parquet` with an empty-credential S3 secret [C] https://raw.githubusercontent.com/ClickHouse/ClickBench/main/duckdb-datalake/create.sql and `.../duckdb-datalake-partitioned/create.sql`
- ClickHouse has matching entries: `clickhouse-datalake/` (`ENGINE = S3('https://clickhouse-public-datasets.s3.eu-central-1.amazonaws.com/hits_compatible/hits.parquet', NOSIGN)`) and `clickhouse-datalake-partitioned/` [C].
- There are also `*-iceberg` entries that write and query Iceberg tables in S3-compatible storage [C, README].
- So a "local Parquet" arm and a "Parquet over HTTP from one origin" arm already exist as official entries with published numbers (table in 1.4). A serving layer in front of the same engine is a third arm on the same queries and data [A].

**A published measure of what distance to the origin costs** [C] https://raw.githubusercontent.com/ClickHouse/ClickBench/main/lib/dataset-bucket.sh : "Reading them across the Atlantic is ruinous for the entries that query S3 at query time. When the daily fleet moved from eu-central-1 to us-east-1 on 2026-07-20, clickhouse-web got ~30x slower on every machine size: the web disk issues many small range reads, so it is bound by round-trip latency rather than bandwidth. clickhouse-datalake, whose reads are large and sequential, lost a milder ~3.8x." ClickBench then mirrored the bucket to us-east-1.

**What the engine vendors publish about remote reads** (each is their own method, none is a standard):
- DuckDB, "Asynchronous I/O in DuckDB" (2026-07-31) [C] https://duckdb.org/2026/07/31/asynchronous-io.html : a query derived from TPC-H Q6 at SF 100 on a single ~22 GB Parquet file in S3 (about 4,880 row groups), EC2 r7i.16xlarge in the bucket's region, five runs, mean reported, with `SET enable_external_file_cache = false;` so every run reads from S3. 8.230 s on v1.5.5, 2.844 s on 2.0.0-dev, 2.227 s tuned. They also report network throughput sampled from the NIC. No standard remote benchmark is cited.
- MotherDuck, DuckDB 2.0 post [C] https://motherduck.com/blog/even-faster-ducks-duckdb-2-0-on-motherduck/ : "cold" = first read from cloud storage; reports cold TPC-H and TPC-DS speedups on S3, Azure and DuckLake without scale factors. Its ClickBench post notes ClickBench is sequential [C] https://motherduck.com/blog/faster-ducks/
- Polars: PDS-H at SF 1000 read from S3 (see 1.6), and the `network` I/O mode in its benchmark repository.
- Datadog (2026-12-07; a vendor with a stake) [C] https://www.datadoghq.com/blog/log-search-engine-benchmark/ : one billion logs (41 GB Parquet) in S3, DuckDB 2.0.0 with the external file cache disabled, cold = engine restarted and page cache dropped before every query. Besides latency it reports **bytes downloaded from S3 and the number of GET requests**, and cost. Those two extra metrics suit a serving layer well [A].
- DuckDB's own benchmark runner pulls ClickBench Parquet and H2O CSV over HTTP (`require httpfs`), but as a loading step [C] (URLs in 1.4 and 1.5).

**DuckDB 2.0 settings that change what a remote-read test measures** [C] https://raw.githubusercontent.com/duckdb/duckdb-web/refs/heads/main/docs/2.0/configuration/overview.md , values also read from DuckDB 2.0.1 [M]:
- `enable_external_file_cache` default `true`: "Allow the database to cache external files like Parquet in memory."
- `external_file_cache_remote_max_block_size` = 2,097,152 bytes [M] ("Larger reads are split into blocks of this size, which are fetched in parallel"); `external_file_cache_remote_min_block_size` = 4096.
- `validate_external_file_cache` default `VALIDATE_ALL`; `parquet_metadata_cache` default `false`; `enable_http_metadata_cache` default `false`; `async_threads` = 4 × cores (16 here); `http_keep_alive` true; `force_download` false.

**Local check of the effect** [M]. A small range-capable HTTP server on 127.0.0.1 serving the `tpchgen-cli` SF 1 files (361,721,488 bytes), DuckDB 2.0.1, one process, views over `read_parquet('http://127.0.0.1:.../x.parquet')`, the 22 queries run twice:

| Server sends `ETag` / `Last-Modified`? | `enable_external_file_cache` | Pass 1 | Pass 2 |
|---|---|---|---|
| no | true (default) | 2,981 GETs, 1.87 GB transferred (5.2× the data), 10.4 s | 2,937 GETs, 1.89 GB, 9.2 s |
| yes | true (default) | 482 GETs, 245 MB (0.68× the data), 3.4 s | 0 GETs, 72 HEADs, 0 bytes, 1.5 s |
| yes | false | 2,960 GETs, 1.89 GB, 10.3 s | 2,894 GETs, 1.96 GB, 9.2 s |
| (local files, same process) | | 1.56 s | 1.51 s |

Reading [A]: whether DuckDB keeps remote data in memory between queries depends on the server sending validators, and it changes transferred bytes by about 8× and time by about 6× in this small test. For a fair three-way comparison the plain-HTTP origin and the product's local address must send the same validator headers, or the cache must be switched off on every arm, and the setting must be stated. Running a fresh process per query (the ClickBench way) removes the effect.

Polars 2.2.0 `pl.scan_parquet("http://127.0.0.1:.../lineitem.parquet")` worked against the same server using range requests (54 GETs, 64 MB for one aggregation) [M].

### 2.2 Is there a recognised benchmark that scales the number of concurrent clients?

- **TPC-H throughput test**: S concurrent query streams, each one session running the 22 queries serially, plus a refresh stream. Minimum S per scale factor is Table 11 (in 1.1): 2 at SF 1, 3 at SF 10, 4 at SF 30, 5 at SF 100, up to 11 at SF 100000. Sponsors may use more. The outcome is one throughput number at a fixed S, not a curve over S. [C]
- **TPC-DS throughput tests**: two tests of Sq streams each, 99 queries per stream; "The value of Sq is any even number larger than or equal to 4", independent of scale factor. Published results commonly use 4 [S]. [C for the rule]
- **ClickBench concurrent-QPS test** (new in 2026, supplementary) [C] https://raw.githubusercontent.com/ClickHouse/ClickBench/main/lib/benchmark-common.sh : after the normal sweep, `BENCH_CONCURRENT_CONNECTIONS` (default 10) workers each cycle through a seeded permutation of the 43 queries for `BENCH_CONCURRENT_DURATION` (default 600) seconds; output "Concurrent QPS: successful queries / window length" and "Concurrent error ratio". The DuckDB entries set the duration to 0 and publish `"concurrent_qps": null`, because "each query forks a fresh full-machine process with no shared scheduler across connections, so the concurrent-QPS test only oversubscribes RAM rather than measuring throughput." Issue #946 (opened 2026-06-12, still open): ten processes of about 7 GB each on a 32 GB machine measured "swap-thrashing throughput"; the maintainer called the metric "supplementary ... not used in the reports" [C] https://github.com/ClickHouse/ClickBench/issues/946
- **Vendor practice**: real-time OLAP vendors publish QPS at a few fixed parallelism levels with a load tool, e.g. Apache Doris with JMeter at 10/30/50 [S]. Not standardised.
- **Finding**: no recognised analytics benchmark was found that takes the number of clients as the swept variable and reports per-client query time. TPC-H's stream rule is the closest citable precedent for "N users each running the full query set at once". A 1/2/5/10/20-client curve is therefore the project's own experimental design on top of a standard workload, and should be described that way [A].

### 2.3 How peer-to-peer and content-delivery systems report scaling

No standard exists; each project uses its own test. The recurring metrics are (a) time to finish a download against the number of concurrent downloaders, (b) the share of bytes that came from peers instead of the origin, and (c) tail percentiles.

- **Dragonfly (CNCF), original README** [C, via an archived mirror] https://raw.githubusercontent.com/akayj/dragonfly/master/README.md : a "Comparison" section with a performance chart (image not viewed) of Dragonfly versus `wget` as the number of clients grows. Test dated 2016-04-20: 200 MB target file, two file-source servers and two Dragonfly servers (24 cores, 64 GB, 2000 Mb/s each), clients with 4 cores, 8 GB, 200 Mb/s. "For Dragonfly the average time of downloading is around 12 seconds no matter how many clients issued the file downloading. and for wget time increased when you have more clients. and by 1200 clients, the file source crash". This is the same comparison as the product's claim (flat line versus rising line) [A].
- **Dragonfly today**: `dfbench` in https://github.com/dragonflyoss/perf-tests reports min / max / average download cost per file-size level (1 B to 30 GB), three runs each [C]. No peer-count sweep there.
- **Uber Kraken** [C] https://raw.githubusercontent.com/uber/kraken/master/README.md : "a test where a 3G Docker image with 2 layers is downloaded by 2600 hosts concurrently (5200 blob downloads), with 300MB/s speed limit on all agents (using 5 trackers and 5 origins)": p50 = 10 s, p99 = 18 s, p99.9 = 22 s, shown as a completion-over-time chart. Claims: "Cluster size and image size do not have a significant impact on download speed", "Supports at least 15k hosts per cluster".
- **Akamai NetSession** (IMC 2013): "peer efficiency" = fraction of bytes served by peers, plotted against the number of registered copies; below 10% under 50 copies, 80% near 10,000; "80% peer efficiency is generally reached with about 25–30 peers".
- **Microsoft Delivery Optimization / eCDN, Peer5, Streamroot**: "% of bytes from peers" or "offload"; eCDN states the ceiling (N−1)/N per peering group. Same file as above.
- **IPFS**: "Design and Evaluation of IPFS" (SIGCOMM 2022) reports publication delay and retrieval delay as distributions measured from probe nodes in several AWS regions, plus network size (2,700 autonomous systems, 152 countries) [C for the abstract] https://arxiv.org/abs/2208.05877 ; median figures such as retrieval "stretch" versus HTTPS are [S]. Protocol Labs' Bitswap test plans (Testground) measure "time to fetch", duplicate blocks and messages exchanged for given numbers of seeders and leechers and file sizes [S] https://research.protocol.ai/blog/2021/beyond-swapping-bits-project-review-and-preview/
- **BitTorrent research**: mean download completion time against swarm size and seed capacity, upload utilisation, and fairness (share ratio); fluid models (Qiu and Srikant 2004) and trace studies (Izal et al. 2004; Pouwelse et al. 2005) [R; titles appeared in search results but the papers were not opened].
- **WebTorrent**: no published scaling benchmark found [R].
- **Theta and similar "P2P CDN" products**: marketing offload percentages only [R].

Conclusion [A]: the closest precedents for the product's chart are Dragonfly's (time versus concurrent clients, against a plain single-origin downloader) and NetSession's (share of bytes from peers versus number of holders). Reporting both, on a standard query workload, matches what the field does.

---

## Question 3. Has Perplexity published a database or analytics benchmark?

- Perplexity (the AI search company) published "CobbleDB: Rebuilding AI Search Storage for Lower Latency and Cost" on 2026-09-14 [C] https://www.perplexity.ai/en-GB/hub/blog/cobbledb . CobbleDB is an in-house distributed **key-value** store in Rust on RocksDB that replaced DynamoDB for serving search records. Published numbers are batch-read latencies against DynamoDB (p50 31.4 ms → 5.60 ms, p99 123 ms → 24.2 ms) and a synthetic test with batches of 10 and 15 keys and values of 100 B to 100 KiB. The post says the production comparison is observational. No benchmark suite, code or dataset was released; "plan to open-source CobbleDB soon". Coverage: https://www.infoq.com/news/2026/09/cobbledb-perplexity/ [C].
- Nothing from Perplexity about analytics, SQL, OLAP or Parquet was found. There is no "Perplexity benchmark" that an analytics project could run.
- Polars does have its own benchmark (PDS-H, section 1.6). "Polars" misheard as "Perplexity" is a plausible explanation; I cannot confirm what the owner meant.

---

## Question 4. Ranked shortlist

Common points for all of them [A]:
- Three arms on identical files and identical engine version and settings: local files; plain HTTP range requests against one origin; through the product. State DuckDB/Polars version, threads, `memory_limit`, and the cache settings from 2.1. Run a fresh engine process per query, or disable `enable_external_file_cache` on every arm, and say which.
- On a 4-core machine, 20 engine processes share 4 cores, so query time rises with client count even on local files. Run the local-files arm at every client count too, and show all three lines; otherwise CPU contention will be mistaken for a network effect.
- Besides time, record bytes fetched from the origin, bytes fetched from peers, and request counts per client (the Datadog and NetSession style metrics).
- Disk arithmetic below assumes the worst case that the origin copy, the publisher's block store and every reader node's cache each hold a full copy of the data read. If the product shares or caps these, more fits.

### 1. ClickBench on Parquet (partitioned files)

- **Why it fits.** The only recognised benchmark that already has both a "local Parquet" entry and a "Parquet over HTTP from an object store" entry for unmodified DuckDB, with published numbers on 4-vCPU machines to sanity-check against. One wide table (105 columns), so every query is column-selective range reads, which is the product's job. Polars has an official entry too.
- **Data source.** `https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{0..99}.parquet` [H]. Queries: `duckdb-parquet-partitioned/queries.sql` (43) and `create.sql` in https://github.com/ClickHouse/ClickBench ; Polars: `polars/queries.sql`.
- **Bytes.** Full set 14,737,666,736 bytes. Three full copies (origin, block store, one reader) are 44 GB, which is over 40 GB. A subset is needed for the client sweep: the first 10 files are 1,486,924,682 bytes, and 22 copies (origin + block store + 20 readers) are 32.7 GB. The first 20 files (2,711,471,866 bytes) fit up to about 12 readers. The full set fits only if the origin and the local-files arm share one copy and reader caches are capped.
- **Memory.** DuckDB completes all 43 queries on the full data on an 8 GiB and a 4 GiB machine (published). For 20 concurrent clients on 15 GB, cap each at about 500–600 MB and 1 thread, on the 10-file subset; this cap was not tested on ClickBench data.
- **Queries.** 43, each run 3 times.
- **Wording.** Follow the ClickBench method: report all three runs per query; cold = first run with the OS page cache dropped and a fresh process; hot = smaller of runs 2 and 3; no result caches; `null` for failures. Say it was run on your own machine, not the standard c6a.4xlarge, and is not a submitted ClickBench entry. If a subset of files is used, say "the 43 ClickBench queries on N of the 100 partition files" and do not compare with published ClickBench numbers. Credit the repository and note its CC BY-NC-SA 4.0 licence. If a summary number is wanted, use the ClickBench formula (geometric mean of `(10ms + t) / (10ms + baseline)`), with the local-files arm as the baseline, and say so.

### 2. Workload derived from TPC-H (the same 22 queries Polars calls PDS-H), SF 1 and SF 10

- **Why it fits.** The most recognised analytics workload; both engines publish on it; eight files of very different sizes; joins across files. It also supplies the only citable rule for concurrent users: at least 2 streams at SF 1 and 3 at SF 10, each running all 22 queries serially.
- **Data source.** Generated locally: `pip install tpchgen-cli` then `tpchgen-cli parquet -s 10 --output-dir sf10` (0.5 GB of RAM, 20 s), or DuckDB `CALL dbgen(sf = 10)` plus `COPY ... TO ... (FORMAT parquet)` (6–11 GB of RAM). Queries: `PRAGMA tpch(n)` / `tpch_queries()` in DuckDB; `queries/polars/q*.py` in pola-rs/polars-benchmark for Polars.
- **Bytes.** SF 1: 361,721,488 (`tpchgen-cli`) or 323,362,371 (DuckDB writer); 22 copies are about 8 GB, so the full 1–20 client sweep fits. SF 10: 3,915,437,487 or 3,419,046,210; origin + block store + N readers fits for N ≤ 8, so use SF 10 at 1, 2 and 5 clients (27.4 GB at 5) and SF 1 for the sweep to 20.
- **Memory.** Per client, measured on local Parquet: SF 1 passes with a 500 MB limit (247 MiB peak); SF 10 passes with a 1 GB limit (815 MiB peak). Twenty clients at SF 1 need about 5 GB; five clients at SF 10 need about 5 GB.
- **Queries.** 22 per stream.
- **Wording.** Put this sentence wherever results appear, including under each chart: "This workload is derived from the TPC-H Benchmark and is not comparable to published TPC-H Benchmark results, as this implementation does not comply with all requirements of the TPC-H Benchmark." Write "derived from TPC-H" every time the name is used, or follow Polars and give the workload its own name. Do not report QphH, price/performance, or anything labelled as the TPC-H power or throughput metric; report seconds per query, total seconds, and the geometric mean of query times. List the deviations: no refresh functions, no load test, no ACID tests, fixed query parameters (DuckDB's extension), no audit, non-prescribed stream order if applicable, data read through a remote layer, which generator. State hardware fully. Never place the numbers next to official TPC results. Note §8.1.4's written-permission sentence (section 1.1).

### 3. Workload derived from TPC-DS, SF 1 (optionally SF 10)

- **Why it fits.** 24 files from a few kilobytes to over a gigabyte and 99 queries that touch many small dimension files, so it exercises many-file and small-block fetching, which the other two do not. DuckDB ships generator and queries.
- **Data source.** DuckDB `CALL dsdgen(sf = 1)` then export each table to Parquet; or `tpcgen-cli tpcds parquet -s 1 --output-dir ...` (not run here). Queries: `PRAGMA tpcds(n)` / `tpcds_queries()`.
- **Bytes.** SF 1: 388,222,873 (22 copies ≈ 8.5 GB). SF 10: 4,144,875,635 (fits up to about 7 readers).
- **Queries.** 99. All 99 ran over Parquet views in DuckDB 2.0.1 at SF 1. No Polars implementation of this workload was found, so it is DuckDB only.
- **Wording.** Same disclaimer with "TPC-DS" substituted. Official TPC-DS results start at 1 TB, so add that this is far below any official scale. Do not report QphDS.

### 4. H2O.ai db-benchmark groupby (optional, weakest fit)

- **Why it might be included.** It is the benchmark DuckDB Labs maintains and Polars is compared on, and it covers the product's "plain CSV" path (one whole-file sequential read). Why it is weak: the benchmark is defined on in-memory data ("Solutions are using in-memory data storage"), so the remote layer is exercised only once, at load.
- **Data source.** `G1_1e7_1e2_0_0.csv` (1e7 rows, about 0.5 GB) from `Rscript _data/groupby-datagen.R 1e7 1e2 0 0`, or `falsa` (unofficial). DuckDB hosts `https://blobs.duckdb.org/duckdb-data/G1_1e7_1e2_5_0.csv.gz` [H] 191,134,733 bytes.
- **Queries.** 10 groupby questions.
- **Wording.** Call it "the groupby questions of the db-benchmark on the 0.5 GB data set, with load over the network included in the time"; that inclusion is a deviation from how the official report times it.

### Not a standard, but expected by readers of peer-to-peer work

A Dragonfly-style chart (median and p95 query time against 1, 2, 5, 10, 20 concurrent clients, three lines) and a NetSession-style chart (share of bytes served by peers against number of clients) on workloads 1 and 2. Label them as the project's own experiment design.

---

## Things that could not be confirmed

- A licence statement for the ClickBench `hits` dataset itself (only the repository licence, CC BY-NC-SA 4.0, was found).
- Row counts per ClickBench partition file (HEAD requests only).
- Parquet size at SF 100 (extrapolated, not generated).
- Existence of a "PDS-DS" benchmark from Polars.
- Whether the TPC EULA applies to results made with re-implemented generators.
- H2O timing rules, AWS instance sizes other than c6a.4xlarge, SSB details, BitTorrent paper details, WebTorrent and Theta: from memory or search summaries only, as tagged.
- The publish date of the MotherDuck DuckDB 2.0 post.
- `tpcgen-cli tpcds` was not run; only `tpchgen-cli` 4.0.0 was.
