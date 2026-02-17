# Mini LSM-Tree Storage Engine

A key-value storage engine based on the LSM-Tree architecture (Java): MemTable (skip list), WAL, SSTable, Bloom Filter, and tiered compaction.

## Features

- **MemTable**: In-memory skip list (CAS lock-free insert) for concurrent put
- **Write-Ahead Log (WAL)**: Buffered append (256KB / 2000 records) with ThreadLocal batching
- **SSTable**: Immutable sorted runs with **sparse index** (every 64 entries) for O(block) get
- **SSTable Read**: MappedByteBuffer cache for lock-free concurrent read
- **Bloom Filter**: Per-SST filter to skip files that do not contain the key
- **Tiered Compaction**: Merge oldest SSTs when count exceeds threshold (≥3 files)

## Quick Start

In the project root (e.g. `D:\Mini LSM-Tree Storage`):

```powershell
# Compile (Windows; use / on Git Bash or WSL)
javac -d out -encoding UTF-8 src\benchmark\Benchmark.java src\bloom\BloomFilter.java src\compaction\TieredCompaction.java src\engine\LsmEngine.java src\memtable\MemTable.java src\memtable\SkipList.java src\sstable\SSTable.java src\wal\WriteAheadLog.java

# Run benchmark (concurrent write + read; params from config)
java -cp out benchmark.Benchmark
```

Benchmark 参数从 **`config/benchmark.properties`** 读取，缺省或文件不存在时用默认值。可调项：`num_keys`、`key_size`、`value_size`、`write_threads`、`read_threads`、`reads_per_thread`、`progress_interval_seconds`（进度打印间隔，0=不打印）。

## Project Layout

```
src/
├── memtable/      # Skip list + MemTable
├── wal/           # Write-Ahead Log
├── sstable/       # SSTable read/write + sparse index
├── bloom/         # Bloom Filter (serialize/load .bf)
├── compaction/    # Tiered compaction (merge + index)
├── engine/        # LsmEngine API
└── benchmark/     # Throughput benchmark
doc/
└── tutorial/      # TUTORIAL.md, INTERVIEW_QA.md
```

## Screenshots

Screenshots and diagrams are under `doc/`:

| Description | Path |
|-------------|------|
| Skip list structure | [doc/tutorial/skip-list.png](doc/tutorial/skip-list.png) |

Add your own (e.g. benchmark output, architecture) in `doc/` and link them here if needed.

![Skip List](doc/tutorial/skip-list.png)

## Docs

- **Tutorial**: [doc/tutorial/TUTORIAL.md](doc/tutorial/TUTORIAL.md) — architecture, implementation phases, and concepts
- **Interview Q&A**: [doc/tutorial/INTERVIEW_QA.md](doc/tutorial/INTERVIEW_QA.md) — common LSM/skip list questions

## Performance (reference)

Benchmark: 100K keys, key 16B / value 100B, 4 write + 4 read threads (config via `config/benchmark.properties`).

**Sample run:**

```
[1/2] Concurrent write: 4 threads, 100000 keys...
  Done. Concurrent write throughput: 112840 writes/s (4 threads)

[2/2] Concurrent read: 4 threads, 200000 reads...
  Done. Concurrent read throughput: 126406 reads/s (4 threads)

[Bloom Filter Stats] Files checked: 285689, Skipped: 140502 (49.2% reduction in disk I/O)
```

| Metric | Throughput (typical) |
|--------|----------------------|
| Concurrent write | ~100K–113K writes/s |
| Concurrent read  | ~110K–126K reads/s  |

- **Write**: 256KB WAL buffer + ThreadLocal record batching reduce lock contention
- **Read**: MappedByteBuffer cache per SST; Bloom filter + sparse index reduce I/O (~50% file skips)

## License

Use as you like for learning and portfolios.
