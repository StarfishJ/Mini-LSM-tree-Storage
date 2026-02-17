# Mini LSM-Tree 存储引擎 · 从零到一完整教程

> 本文档面向零基础学习者，将理论与实践结合，每个模块附带「八股知识点」便于面试准备。

---

## 目录
1. [Part 0: LSM-Tree 是什么？](#part-0-lsm-tree-是什么)
2. [Part 1: 总体架构设计](#part-1-总体架构设计)
3. [Part 2: MemTable + Skip List](#part-2-memtable--skip-list)
4. [Part 3: Write-Ahead Log (WAL)](#part-3-write-ahead-log-wal)
5. [Part 4: SSTable 与 Sorted Run](#part-4-sstable-与-sorted-run)
6. [Part 5: Bloom Filter](#part-5-bloom-filter)
7. [Part 6: Compaction (Tiered)](#part-6-compaction-tiered)
8. [Part 7: 实现路线图](#part-7-实现路线图)
9. [附录: 常见面试题](#附录-常见面试题)

---

## Part 0: LSM-Tree 是什么？

### 核心思想

LSM-Tree（Log-Structured Merge-Tree）是一种**写优化**的存储结构，由 O'Neil 等人 1996 年提出。核心思想：

- **写入**：先写内存（快），再异步刷盘（批量、顺序写，充分利用磁盘 I/O）
- **读取**：可能查内存 + 多级磁盘文件，需要做合并/取舍



### 为什么需要 LSM-Tree？

| 问题 | 传统 B+ 树 | LSM-Tree |
|------|------------|----------|
| 随机写 | 大量随机 I/O，慢 | 顺序写为主，快 |
| 写放大 | 单次写可能触发多次磁盘操作 | 批量合并，摊薄写放大 |
| 读性能 | 通常更优 | 可能需查多层，读路径更复杂 |


B+ Tree 做的是 in-place update，每次写都可能要随机写磁盘，读性能好但写会有随机 I/O 的开销。LSM-Tree 把所有写入先放到内存的 MemTable 里，再顺序刷盘成 SSTable

B+ Tree 就像一本已经印好的字典，你要插入一个新单词，必须翻到它该在的那一页去写，每次翻到的页码都不同。
LSM-Tree 就像你先把所有新单词记在便签纸上（MemTable），攒够了之后，拿一本全新的空白笔记本，把便签纸上的单词排好序，从第一页抄到最后一页。

写多读少的场景比如日志收集、时序数据、消息队列底层存储，基本都用 LSM-Tree；而读多写少的场景比如传统关系型数据库，更倾向 B+ Tree。
**八股知识点**：
- LSM-Tree 的设计目标：**牺牲部分读性能，换取高吞吐写入**
- 典型应用：RocksDB、LevelDB、Cassandra、HBase 等

LSM-Tree buffers all writes in an in-memory MemTable. When it's full, the entire contents are sorted and flushed as a brand-new SSTable file — just one continuous append from start to finish. The disk head never jumps around, so throughput is maximized.

---

## Part 1: 总体架构设计

### 1.1 数据流概览

```
                    ┌─────────────────────────────────────────────────────────┐
                    │                     LSM-Tree Engine                       │
                    └─────────────────────────────────────────────────────────┘

  PUT(k,v)  ──►  [WAL Append] ──►  [MemTable Insert (Skip List)]
                                       │
                                       │ MemTable 满 / 达到阈值
                                       ▼
                              [Flush to SSTable]
                                       │
                                       ▼
                    ┌──────────────────────────────────────────┐
                    │  L0 (可能有重叠)  L1  L2  L3  ...        │
                    │  [SST1] [SST2]   [SST3] [SST4] ...       │
                    │  + Bloom Filter per SSTable              │
                    └──────────────────────────────────────────┘
                                       │
                                       │ Compaction (Tiered)
                                       ▼
                              合并、去重、排序、落盘

  GET(k)   ──►  MemTable ──► L0 SSTables ──► L1 ──► ...  (按层级查)
                    │              │
                    │              └── 每层先用 Bloom Filter 过滤，减少 I/O
                    └── 找到即返回（注意 tombstone 语义）
```

### 1.2 核心组件清单

| 组件 | 作用 | 八股关键词 |
|------|------|------------|
| MemTable | 内存中的可变有序结构 | Skip List、并发安全 |
| WAL | 写前日志，崩溃恢复 | 持久化、顺序追加、Redo |
| SSTable | 不可变磁盘文件 | 有序、分段、索引 |
| Bloom Filter | 快速判断 key 是否存在 | 假阳性、无假阴性、节省 I/O |
| Compaction | 合并、去重、分层 | Tiered / Leveled、写放大、读放大 |

---

## Part 2: MemTable + Skip List

### 2.1 MemTable 的作用

MemTable 是**内存中的可变有序结构**，LSM-Tree 在内存中的写入缓冲区， 所有写操作首先写入 MemTable，保证：
- 写入路径极短（无磁盘 I/O）
- 内部按 key 有序，便于后续 flush 成有序 SSTable

### 2.2 为什么用 Skip List 而不是红黑树 / AVL？

| 结构 | 插入 | 查找 | 范围扫描 | 并发 |
|------|------|------|----------|------|
| 红黑树 | O(log n) | O(log n) | 需中序遍历 | 锁粒度大 |
| Skip List | O(log n) 期望 | O(log n) 期望 | 天然链表顺序 | 无锁/细粒度锁友好 |

**八股知识点**：
- Skip List：多层链表，每层是下一层的「快车道」，期望查找 O(log n)
- LevelDB / RocksDB 使用 Skip List 实现 MemTable，便于 **无锁并发写**（仅写路径）
- 本实现：`AtomicReferenceArray` + CAS 插入，无锁并发 put；`approximateSize` 用 AtomicLong

![Skip List](skip-list.png)

### 2.3 MemTable 接口设计（Java）

```java
// sudo code
public interface MemTable {
    void put(byte[] key, byte[] value);   // 插入/更新
    byte[] get(byte[] key);               // 查找，可能返回 null
    void delete(byte[] key);              // 逻辑删除（插入 tombstone）
    Iterator<Entry> scan();               // 用于 flush 时顺序遍历
    long approximateSize();               // 估算大小，用于判断是否 flush
}
```

### 2.4 学习建议

1. 先实现一个单线程的 Skip List
2. 再封装成 MemTable，支持 put/get/delete
3. 理解「按 key 有序」在 flush 时的价值

---

## Part 3: Write-Ahead Log (WAL)

### 3.1 为什么需要 WAL？

MemTable 在内存中，进程崩溃会丢失。WAL 解决：
- **持久化**：先写 WAL，再写 MemTable，崩溃后可恢复
- **顺序写**：WAL 只追加，充分利用磁盘顺序 I/O

### 3.2 WAL 工作流程

```
PUT(k,v) ──► 1. Append(k,v) 到 WAL 文件
             2. 若 WAL 落盘成功，再写入 MemTable
             3. 若崩溃：重启后从 WAL 重放，重建 MemTable
```

**八股知识点**：
- WAL 属于 **Redo Log** 思想：先记日志，再改内存/数据
- 与 MySQL binlog、Redis AOF 等概念类似
- 设计要点：**原子性**（每次 append 要么完整写入，要么不写入）

本实现：256KB / 2000 条记录批量 flush；ThreadLocal `ByteBuffer` 在锁外组包，缩短临界区，降低多线程争用。

### 3.3 WAL 文件格式（简化）

```
[Record1][Record2][Record3]...
每个 Record: [length:4bytes][type:1byte][key_len:4][key][value_len:4][value]
type: 0=Put, 1=Delete
```

### 3.4 Flush 时 WAL 的处理

- MemTable flush 成 SSTable 后，**可以**新建一个 WAL 文件，旧 WAL 可删除
- 这样恢复时只需重放「未 flush 的」WAL

---

## Part 4: SSTable 与 Sorted Run

### 4.1 SSTable 是什么？

SSTable = **S**orted **S**tring **T**able，即**按键有序**的不可变键值对序列。

- 不可变：一旦生成，不再修改，只有 Compaction 时合并
- 有序：支持二分查找、范围扫描

### 4.2 SSTable 文件结构（简化）

```
┌─────────────────────────────────────────────────────┐
│ Data Block 1 │ Data Block 2 │ ... │ Data Block N    │
├─────────────────────────────────────────────────────┤
│ Index Block（每个 Data Block 的起始 key + 偏移）     │
├─────────────────────────────────────────────────────┤
│ Meta (Block 数量、压缩类型等)                        │
├─────────────────────────────────────────────────────┤
│ Footer（固定大小，指向 Index Block 位置）            │
└─────────────────────────────────────────────────────┘
```

**八股知识点**：
- Index Block：避免二分查找时读取整个文件，先查索引定位 Block
- 分块（Block）：通常 4KB–64KB，平衡 I/O 与索引大小

本实现：稀疏索引（每 64 条一个 index entry，索引在文件末尾）；get 先读索引、二分定位块，只扫一个块。读路径使用 **MappedByteBuffer** 缓存，多线程 `duplicate()` 后无锁并发读。

### 4.3 Sorted Run 与层级

- **Sorted Run**：一次 flush 或一次 compaction 产生的一组有序数据
- **L0**：可能有多个 Run，**key 范围可能重叠**，读时要合并
- **L1, L2, ...**：每层内 Run 的 key 范围**不重叠**（Leveled 风格）或按 Tiered 策略组织

---

## Part 5: Bloom Filter

### 5.1 作用

快速判断「key 是否**一定不存在**」于某个 SSTable：
- 若 BF 说不存在 → 可跳过该 SSTable，**节省磁盘 I/O**
- 若 BF 说可能存在 → 仍需读 SSTable 确认（有假阳性）

### 5.2 原理简述

- 位数组 + k 个哈希函数
- 插入：对 key 做 k 次哈希，将对应位设为 1
- 查询：对 key 做 k 次哈希，若任一位为 0 → 一定不存在；全为 1 → 可能存在

**八股知识点**：
- **假阳性**：可能误判存在，但**无假阴性**（存在的一定会通过）
- 公式：m/n 越大、k 越合适，假阳性率越低
- 典型 m/n = 10, k ≈ 7 时，假阳性率约 1%

### 5.3 在 LSM 中的使用

- 每个 SSTable 一个 Bloom Filter（.sst.bf 文件）
- GET(key) 时：先查 BF，若某 SSTable 的 BF 说不存在，直接跳过
- 引擎 close 时打印 Bloom Filter 统计（检查数、跳过数、I/O 减少百分比）；典型可减少约 50% 的无效文件访问

---

## Part 6: Compaction (Tiered)

### 6.1 为什么需要 Compaction？

- 多个 SSTable 存在重复、过期、已删除的 key
- 读时需要查多个文件，读放大严重
- Compaction：合并、去重、丢弃 tombstone，减少文件数量和读路径

### 6.2 Tiered vs Leveled Compaction

| 策略 | 思路 | 写放大 | 读放大 |
|------|------|--------|--------|
| Tiered | 同层多个 Run 合并成更大的 Run 推到下一层 | 低 | 高（每层多个 Run） |
| Leveled | 每层 Run 的 key 不重叠， compaction 时与下一层合并 | 高 | 低 |

你的项目采用 **Tiered**，写入性能更好，适合写多读少场景。

### 6.3 Tiered Compaction 流程（简化）

1. L0 有 T 个 Run（如 T=4）→ 合并成 1 个大 Run，推到 L1
2. L1 同理，达到阈值则合并推到 L2
3. 合并时：多路归并，去重（保留最新版本），丢弃已 delete 的 tombstone

**八股知识点**：
- **写放大**：一次逻辑写可能触发多次物理写（flush + 多次 compaction）
- **空间放大**：未 compaction 时，同一 key 存多份

---

## Part 7: 实现路线图

### Phase 1：基础结构（1–2 周）

1. 实现 Skip List（可参考 LeetCode 1206）
2. 实现 MemTable（put/get/delete + 有序迭代）
3. 单元测试：插入、查找、删除、遍历

### Phase 2：持久化（1–2 周）

1. 实现 WAL：append-only 文件，记录格式
2. 实现 WAL 恢复：启动时重放，重建 MemTable
3. 实现 MemTable → SSTable 的 flush（简化版：全量写入一个有序文件）
4. 实现 SSTable 的读取（二分查找或 Index Block）

### Phase 3：优化（1–2 周）

1. 为每个 SSTable 添加 Bloom Filter
2. 实现 Tiered Compaction
3. 多线程：MemTable 用 CAS 无锁 SkipList；WAL 加大缓冲、ThreadLocal 组包；SSTable 用 MappedByteBuffer 缓存实现无锁读

### Phase 4： benchmark（约 1 周）

1. 配置 `config/benchmark.properties`：`num_keys`、`write_threads`、`read_threads` 等
2. 测试：写吞吐（writes/s）、随机读吞吐（reads/s）；典型 ~100K writes/s、~110K reads/s（4 线程，10 万 key）
3. 引擎 close 时打印 Bloom Filter 统计（检查数、跳过数、I/O 减少百分比）

### 推荐项目结构

```
src/
├── memtable/
│   ├── SkipList.java           # CAS 无锁跳表
│   └── MemTable.java           # put/get/delete + scan
├── wal/
│   └── WriteAheadLog.java      # 256KB 缓冲 + ThreadLocal 组包
├── sstable/
│   └── SSTable.java            # 写 + 稀疏索引 + get(MappedByteBuffer)
├── bloom/
│   └── BloomFilter.java
├── compaction/
│   └── TieredCompaction.java   # Tiered 合并
├── engine/
│   └── LsmEngine.java          # 对外 API: put, get, delete
├── benchmark/
│   └── Benchmark.java          # 并发写 + 读压测
└── test/
    └── SimpleTest.java         # 基础 put/get/delete 正确性测试
```

---

## 附录: 常见面试题

1. **LSM-Tree 和 B+ 树的区别？**  
   答：LSM 写优化，顺序写为主；B+ 读优化，随机写多。LSM 适合写多读少。

2. **为什么 MemTable 用 Skip List 不用 B+ 树？**  
   答：Skip List 实现简单，天然支持有序遍历，并发友好（无锁/细粒度锁）。

3. **WAL 的作用？**  
   答：崩溃恢复，保证已提交写入不丢失；顺序写，性能好。

4. **Bloom Filter 的假阳性和假阴性？**  
   答：有假阳性，无假阴性。不存在的可能被误判为存在；存在的不会被判为不存在。

5. **Tiered 和 Leveled Compaction 的区别？**  
   答：Tiered 同层多 Run 合并后下推，写放大小、读放大大；Leveled 每层 key 不重叠，读放大小、写放大大。

6. **什么是写放大、读放大、空间放大？**  
   答：写放大 = 逻辑写触发的物理写倍数；读放大 = 读一个 key 需读的块数；空间放大 = 同一 key 多版本占用空间。

---

## 参考资料

- [LevelDB 官方文档](https://github.com/google/leveldb)
- [RocksDB 架构](https://rocksdb.org/)
- 论文：*The Log-Structured Merge-Tree (LSM-Tree)*, O'Neil et al., 1996

---

*祝学习顺利，面试顺利！*
