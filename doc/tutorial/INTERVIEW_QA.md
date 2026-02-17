# LSM-Tree Storage Engine — Interview Q&A (Grilling Edition)

A comprehensive collection of interview questions and answers for the Mini LSM-Tree project. Covers fundamentals, design trade-offs, and deep-dive follow-ups.

---

## Table of Contents

1. [LSM-Tree Fundamentals](#1-lsm-tree-fundamentals)
2. [MemTable & Skip List](#2-memtable--skip-list)
3. [Write-Ahead Log (WAL)](#3-write-ahead-log-wal)
4. [SSTable](#4-sstable)
5. [Bloom Filter](#5-bloom-filter)
6. [Compaction](#6-compaction)
7. [System Design & Trade-offs](#7-system-design--trade-offs)
8. [Project-Specific Deep Dives](#8-project-specific-deep-dives)
9. [Behavioral & Scenario Questions](#9-behavioral--scenario-questions)

---

## 1. LSM-Tree Fundamentals

### Q1.1: What is LSM-Tree and what problem does it solve?

**Answer:**

LSM-Tree (Log-Structured Merge-Tree) is a write-optimized storage structure proposed by O'Neil et al. in 1996. It addresses the poor performance of traditional B+ trees under high write workloads.

**Core idea:** Batch writes in memory first, then flush to disk sequentially. Reads may need to check multiple levels (memory + on-disk tiers).

**Problem it solves:** Random disk I/O is slow. LSM converts many small random writes into fewer large sequential writes by buffering in memory and merging on disk.

---

### Q1.2: LSM-Tree vs B+ Tree — when would you choose each?

| Aspect | B+ Tree | LSM-Tree |
|--------|---------|----------|
| Write pattern | In-place update, random I/O | Append-only, sequential I/O |
| Write throughput | Lower | Higher (often 10x+) |
| Read latency | Lower, single path | Higher, may check multiple levels |
| Space amplification | Lower | Higher (until compaction) |
| Best for | Read-heavy, point lookups | Write-heavy, log/event ingestion |

**Answer:** Choose LSM when write throughput matters more than read latency (e.g., logging, metrics, time-series). Choose B+ when reads dominate and latency is critical (e.g., OLTP primary index).

---

### Q1.3: Name real-world systems that use LSM-Tree.

**Answer:** LevelDB, RocksDB (Facebook/Meta), Apache Cassandra, HBase, DynamoDB (under the hood), TiKV, etc. RocksDB powers many Meta services and MySQL's MyRocks storage engine.

---

### Q1.4: What are the main components of an LSM-Tree engine?

**Answer:**

1. **MemTable** — in-memory mutable sorted structure (e.g., skip list)
2. **WAL** — write-ahead log for crash recovery
3. **Immutable MemTable(s)** — frozen MemTable(s) pending flush
4. **SSTables** — immutable sorted on-disk files, organized in levels
5. **Bloom Filters** — per-SSTable probabilistic filters to skip files on lookup
6. **Compaction** — background process to merge SSTables and reclaim space

---

## 2. MemTable & Skip List

### Q2.1: Why use Skip List for MemTable instead of Red-Black Tree or B+ Tree?

**Answer:**

| Structure | Insert | Lookup | Range scan | Concurrency |
|-----------|--------|--------|------------|-------------|
| Red-Black / AVL | O(log n) | O(log n) | In-order traversal | Coarse locking |
| B+ Tree | O(log n) | O(log n) | Leaf-linked list | Complex rebalancing |
| Skip List | O(log n) expected | O(log n) expected | Native linked-list order | Lock-free / fine-grained lock friendly |

**Reasons:**
1. **Concurrency:** Skip list allows lock-free or fine-grained lock writes; no rebalancing.
2. **Simplicity:** Easier to implement correctly than balanced trees.
3. **Range scan:** Natural linked-list ordering; no need for in-order traversal.
4. **LevelDB/RocksDB choice:** Both use skip list for MemTable.

---

### Q2.2: Explain how a Skip List works. What is the expected height?

**Answer:**

A skip list is a multi-level linked list. Each level is a "fast lane" over the level below. For each inserted node, we probabilistically promote it to higher levels (typically 50% per level).

**Lookup:** Start from top level, move right until the next key is >= target; then go down. Repeat until level 0.

**Expected height:** O(log n) with high probability when using p=1/2 for promotion.

---

### Q2.3: How do you handle deletes in MemTable?

**Answer:** Use a **tombstone** — a special marker (e.g., null value or type flag) that indicates the key is logically deleted. On lookup, if we find a tombstone before any real value, we return "not found." Tombstones are discarded during compaction once we're sure no older version exists.

---

### Q2.4: When do you trigger a MemTable flush?

**Answer:** When the MemTable size exceeds a threshold (e.g., 4MB in LevelDB). At that point:
1. Freeze the current MemTable (make it immutable)
2. Create a new MemTable for new writes
3. Create a new WAL file
4. Asynchronously flush the immutable MemTable to an SSTable
5. Delete the old WAL once flush completes

---

## 3. Write-Ahead Log (WAL)

### Q3.1: Why do we need WAL? What happens without it?

**Answer:**

MemTable lives in memory. A crash would lose all unflushed data. WAL provides:
- **Durability:** Write to WAL first, then MemTable. After crash, replay WAL to reconstruct MemTable.
- **Sequential I/O:** Append-only writes are much faster than random writes.

Without WAL: any data in MemTable that hasn't been flushed is lost on crash.

---

### Q3.2: WAL vs Redo Log vs Binlog — how do they relate?

**Answer:**

- **WAL (LSM):** Redo-style log; records every put/delete before applying to MemTable. Used for crash recovery.
- **Redo Log (e.g., InnoDB):** Records physical/logical changes to pages. Replay to restore committed transactions after crash.
- **Binlog (MySQL):** Logical log of SQL or row changes. Used for replication and point-in-time recovery.

Common theme: **Log before apply** — durability via sequential append.

---

### Q3.3: When can you delete an old WAL file?

**Answer:** After the MemTable it covers has been successfully flushed to an SSTable. At that point, the data is durable on disk; the WAL for that MemTable is redundant and can be removed.

---

### Q3.4: How do you ensure WAL record atomicity?

**Answer:**
1. Write full record to buffer
2. Use a length prefix so reader knows record boundaries
3. Flush/sync before considering the write "committed"
4. On recovery, skip truncated/incomplete records at end of file
5. Optional: checksum per record for corruption detection

---

## 4. SSTable

### Q4.1: What is an SSTable? Why immutable?

**Answer:**

**SSTable** = Sorted String Table — an on-disk, key-sorted, immutable sequence of key-value pairs.

**Why immutable:**
- No in-place updates → no random writes
- Safe for concurrent reads without locking
- Simplifies compaction (merge files, don't update them)

---

### Q4.2: Describe the typical structure of an SSTable file.

**Answer:**

```
[Data Block 1][Data Block 2]...[Data Block N]
[Index Block]  — start key + offset for each data block
[Metadata]
[Footer]       — fixed size, points to index block
```

- **Data blocks:** Typically 4KB–64KB. Store sorted KV pairs.
- **Index block:** Lets us binary-search which block to read instead of scanning the whole file.
- **Footer:** Fixed size for easy seek-from-end; contains index block location.

---

### Q4.3: What is a Sorted Run? How does L0 differ from L1+?

**Answer:**

**Sorted Run:** One output of a flush or compaction — a single sorted sequence.

**L0:** Multiple runs may have overlapping key ranges (no merge at flush). Reads must merge/check all L0 files.

**L1+ (Leveled style):** Runs in each level have non-overlapping key ranges. At most one file per level contains a given key.

---

### Q4.4: How do you perform a point lookup in an SSTable?

**Answer:**
1. Check Bloom filter — if "definitely not present," skip file
2. Binary search in index block to find the data block that may contain the key
3. Read that block (optionally with block cache)
4. Linear/binary search within block for the key

---

## 5. Bloom Filter

### Q5.1: What are false positives and false negatives in a Bloom filter?

**Answer:**

- **False positive:** The filter says "maybe present" but the key is actually absent. We may do an unnecessary disk read.
- **False negative:** The filter says "definitely absent" but the key is actually present. We would incorrectly return "not found."

**LSM usage:** We must have **no false negatives**. False positives are acceptable (extra read); false negatives would violate correctness.

---

### Q5.2: How does a Bloom filter work? Why no false negatives?

**Answer:**

- Bit array of size *m*, *k* hash functions
- **Add:** Hash key with each of *k* functions, set those bits to 1
- **Query:** Hash key with each of *k* functions; if any bit is 0 → definitely not present; if all 1 → maybe present

**No false negatives:** If key was added, all *k* bits were set to 1. So we never say "absent" for a key that was added.

---

### Q5.3: How do you tune Bloom filter size and number of hash functions?

**Answer:**

For *n* expected elements and target false positive rate *p*:
- *m* ≈ -n·ln(p) / (ln 2)²  (bits)
- *k* ≈ (m/n)·ln 2

Example: n=1M, p=0.01 → m≈9.6M bits, k≈7. Trade-off: larger *m* lowers false positives but uses more memory.

---

### Q5.4: How does Bloom filter reduce disk I/O in LSM?

**Answer:** On GET(key), we check Bloom filter for each candidate SSTable. If it says "definitely not present," we skip that file entirely. For workloads with many "key not found" lookups, this can cut disk I/O dramatically (e.g., 95% reduction in unnecessary reads).

---

## 6. Compaction

### Q6.1: Why do we need compaction?

**Answer:**

1. **Reduce read amplification:** Fewer files to check per lookup
2. **Reclaim space:** Remove obsolete versions and tombstones
3. **Control space amplification:** Same key stored in multiple files
4. **Improve range scan:** Fewer files to merge

---

### Q6.2: Tiered vs Leveled Compaction — explain the difference.

**Answer:**

| Strategy | How it works | Write amplification | Read amplification |
|----------|--------------|---------------------|---------------------|
| **Tiered** | Merge multiple runs in same level into one bigger run, push down | Lower | Higher (many runs per level) |
| **Leveled** | Each level has non-overlapping runs; compact with next level to maintain non-overlap | Higher | Lower (at most one file per level per key) |

**Tiered:** Better for write-heavy, read-light (e.g., logging).  
**Leveled:** Better for read-heavy, mixed workloads (RocksDB default).

---

### Q6.3: What is write amplification? How does compaction cause it?

**Answer:**

**Write amplification** = (physical bytes written) / (logical bytes written).

A single logical put can cause:
1. WAL write
2. MemTable insert
3. SSTable write on flush
4. Multiple re-writes during compaction as data moves down levels

Tiered has lower write amplification; Leveled can have 10–30x in worst case.

---

### Q6.4: What is read amplification?

**Answer:**

**Read amplification** = number of disk reads (or blocks read) to serve one logical read.

In LSM: may need to check MemTable + multiple SSTables across levels. Bloom filters reduce this by skipping files; compaction reduces it by having fewer, larger runs.

---

### Q6.5: How do you handle tombstones during compaction?

**Answer:** During merge, if we see a tombstone and no older version of the key in lower levels, we drop both the tombstone and the key — it's fully deleted. If an older version might still exist in a lower level, we keep the tombstone so the delete takes effect.

---

## 7. System Design & Trade-offs

### Q7.1: Explain the three amplifications in LSM.

**Answer:**

1. **Write amplification:** Logical write triggers many physical writes (WAL, flush, compaction)
2. **Read amplification:** One logical read may touch MemTable + many SSTable blocks
3. **Space amplification:** Same key stored in multiple levels before compaction; tombstones add overhead

---

### Q7.2: How would you scale this engine for production?

**Answer:**

- **Sharding:** Partition keys across multiple LSM instances
- **Compaction throttling:** Limit I/O to avoid impacting foreground traffic
- **Tunable parameters:** Block size, MemTable size, compaction strategy
- **Monitoring:** Compaction lag, read/write amplification, stall conditions
- **Column families (RocksDB-style):** Separate MemTables/WALs per logical group

---

### Q7.3: How do you achieve thread-safe concurrent writes?

**Answer:**

- **Single-writer:** One thread owns writes; others queue (simple, common)
- **Concurrent MemTable:** Lock-free skip list (LevelDB approach) — writers only touch the insert path, no rebalancing
- **WAL:** Single appender with mutex, or lock-free queue + dedicated writer thread

---

## 8. Project-Specific Deep Dives

### Q8.1: How did you benchmark 120K writes/s and 45K reads/s?

**Answer (prepare your own numbers):**

- 1M KV pairs, fixed key/value sizes (e.g., 16B key, 100B value)
- Write test: sequential or random puts, measure throughput
- Read test: random gets after data loaded
- Environment: SSD, fsync policy (e.g., sync per write vs batch), JVM warm-up
- Compare: with/without Bloom filter, with/without compaction

---

### Q8.2: How did you measure "95% reduction in unnecessary disk I/O"?

**Answer (prepare your own methodology):**

- Count disk reads per logical get with and without Bloom filter
- Workload: many lookups for non-existent keys
- Without BF: must read every candidate SSTable
- With BF: skip files where BF says "not present"
- Reduction = (reads_without_BF - reads_with_BF) / reads_without_BF

---

### Q8.3: What was the hardest part of your implementation?

**Answer (suggested):**

- Compaction logic (multi-way merge, correctness)
- Correct byte-order comparator for keys
- Crash recovery and WAL replay edge cases
- Concurrency bugs in MemTable or WAL

Pick one and have a concrete story.

---

### Q8.4: If you had more time, what would you add?

**Answer (suggested):**

- Leveled compaction option
- Block cache
- Snapshot / MVCC
- Range scan optimization
- Compression (Snappy, Zstd)
- Metrics and observability

---

## 9. Behavioral & Scenario Questions

### Q9.1: A user reports reads are slow after heavy writes. How do you debug?

**Answer:**

- Check compaction lag — too many L0 files?
- Check read amplification — how many SSTables per lookup?
- Bloom filter effectiveness — false positive rate?
- Block cache hit rate
- Consider tuning: compaction parallelism, level sizes, Bloom filter bits per key

---

### Q9.2: After a crash, recovery is very slow. Why and how to fix?

**Answer:**

- Large WAL to replay — need to rebuild big MemTable
- Mitigations: smaller MemTable, more frequent flush; parallel WAL replay if possible; consider splitting WAL by segment

---

### Q9.3: How would you add range scan (e.g., keys in [a, b])?

**Answer:**

- MemTable: iterate skip list in order
- SSTables: use index blocks to find relevant blocks, merge sorted iterators across files
- Order: MemTable first (newest), then L0 (newest first), then L1, L2, ... dedupe by key, keep newest

---

## Quick Reference Card

| Concept | One-liner |
|---------|-----------|
| LSM | Write-optimized; batch in memory, sequential flush |
| Skip List | O(log n) expected; concurrent-friendly; used for MemTable |
| WAL | Redo log; crash recovery; append-only |
| SSTable | Immutable sorted KV file; index + data blocks |
| Bloom Filter | No false negatives; reduces I/O on "not found" |
| Tiered | Low write amp, high read amp |
| Leveled | High write amp, low read amp |
| Tombstone | Logical delete; dropped in compaction |
| Write amp | Physical writes / logical writes |
| Read amp | Disk reads per logical read |

---

*Good luck with your interviews.*
