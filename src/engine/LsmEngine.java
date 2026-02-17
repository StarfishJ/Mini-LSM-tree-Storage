package engine;

import bloom.BloomFilter;
import compaction.TieredCompaction;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import memtable.MemTable;
import sstable.SSTable;
import wal.WriteAheadLog;

/**
 * Mini LSM-Tree storage engine external API
 *
 * Usage:
 *   LsmEngine engine = new LsmEngine("./data");
 *   engine.put("key1".getBytes(), "value1".getBytes());
 *   byte[] value = engine.get("key1".getBytes());
 *   engine.delete("key1".getBytes());
 *   engine.close();
 */
public class LsmEngine implements AutoCloseable {

    private static final long MEMTABLE_THRESHOLD = 4 * 1024 * 1024;  // 4MB
    private static final String WAL_FILE = "wal.log";
    private static final String SST_PREFIX = "sstable_";
    private static final String SST_SUFFIX = ".sst";
    private static final Pattern SST_PATTERN = Pattern.compile("sstable_(\\d+)\\.sst");

    private static final double BLOOM_FALSE_POSITIVE_RATE = 0.01;
    /** SST file threshold for compaction */
    private static final int COMPACTION_SST_THRESHOLD = 3;
    /** The number of oldest SST files to select for compaction */
    private static final int COMPACTION_PICK_COUNT = 2;
    /** The estimated number of keys for the new SST file's BloomFilter (used to allocate BF capacity) */
    private static final int COMPACTION_BF_EXPECTED_ENTRIES = 50_000;

    private final Path dataDir;
    private volatile MemTable memTable;
    private WriteAheadLog wal;
    private long nextSstSeq;
    private final Map<Path, BloomFilter> bloomFilterCache = new ConcurrentHashMap<>();
    /** Cache of memory-mapped SST files for lock-free concurrent read. */
    private final Map<Path, ByteBuffer> sstMappedCache = new ConcurrentHashMap<>();
    private volatile List<Path> cachedSstPaths;
    private final AtomicLong bloomFilterSkips = new AtomicLong(0);
    private final AtomicLong totalFilesChecked = new AtomicLong(0);
    /** Only held when flushing or closing (swap MemTable/WAL). put() and get() are otherwise lock-free. */
    private final ReentrantReadWriteLock engineLock = new ReentrantReadWriteLock();

    public LsmEngine(String dataDir) throws IOException {
        this.dataDir = Paths.get(dataDir);      // data directory
        Files.createDirectories(this.dataDir);  // create data directory if it doesn't exist

        this.memTable = new MemTable();         // create new MemTable
        this.nextSstSeq = findMaxSstSeq() + 1;  // find the next SSTable sequence number

        Path walPath = this.dataDir.resolve(WAL_FILE);
        WriteAheadLog.recover(walPath, new WriteAheadLog.RecordHandler() {
            // recover the MemTable from the WAL
            @Override
            public void put(byte[] key, byte[] value) {
                memTable.put(key, value);
            }

            // recover the MemTable from the WAL
            @Override
            public void delete(byte[] key) {
                memTable.delete(key);
            }
        });

        this.wal = new WriteAheadLog(walPath);
        
        // refresh the SST file list cache
        refreshSstCache();
    }
    
    /** refresh the SST file list cache (called after flush/compact), and close the channel corresponding to the deleted file. */
    private void refreshSstCache() {
        try {
            List<Path> newList = listSstPathsBySeqAsc();
            java.util.Collections.reverse(newList);
            cachedSstPaths = newList;
            java.util.Set<Path> valid = new java.util.HashSet<>(newList);
            for (Map.Entry<Path, ByteBuffer> e : new java.util.HashMap<>(sstMappedCache).entrySet()) {
                if (!valid.contains(e.getKey())) {
                    sstMappedCache.remove(e.getKey());
                }
            }
        } catch (IOException e) {
            cachedSstPaths = new java.util.ArrayList<>();
        }
    }

    /**
     * Find the maximum SSTable sequence number
     */
    private long findMaxSstSeq() {
        try (Stream<Path> files = Files.list(dataDir)) {  // list all files in the data directory
            return files
                    .map(Path::getFileName)
                    .map(Path::toString)
                    .filter(name -> name.startsWith(SST_PREFIX) && name.endsWith(SST_SUFFIX))
                    .map(name -> {
                        Matcher m = SST_PATTERN.matcher(name);
                        if (m.matches()) {
                            return parseLongFromDigits(m.group(1));
                        } else {
                            return 0L;
                        }
                    })
                    .max(Long::compareTo)
                    .orElse(0L);
        } catch (IOException e) {
            return 0;
        }
    }

    /**
     * Write or update key-value. Holds readLock during WAL append + MemTable put so flush() cannot close WAL mid-append; then may trigger flush under writeLock.
     */
    public void put(byte[] key, byte[] value) throws IOException {
        engineLock.readLock().lock();
        try {
            if (value == null) {
                wal.appendDelete(key);
                memTable.delete(key);
            } else {
                wal.appendPut(key, value);
                memTable.put(key, value);
            }
        } finally {
            engineLock.readLock().unlock();
        }
        if (memTable.approximateSize() >= MEMTABLE_THRESHOLD) {
            engineLock.writeLock().lock();
            try {
                if (memTable.approximateSize() >= MEMTABLE_THRESHOLD) {
                    flush();
                }
            } finally {
                engineLock.writeLock().unlock();
            }
        }
    }

    /**
     * Find value by key, return null if not found. Concurrent with put() and other get().
     */
    public byte[] get(byte[] key) throws IOException {
        MemTable m = memTable;
        if (m.containsKey(key)) {
            return m.get(key);
        }
        List<Path> sstPaths = cachedSstPaths;
        if (sstPaths == null || sstPaths.isEmpty()) {
            return null;
        }
        for (Path p : sstPaths) {
            totalFilesChecked.incrementAndGet();
            BloomFilter bf = loadBloomFilter(p);
            if (bf != null && !bf.mightContain(key)) {
                bloomFilterSkips.incrementAndGet();
                continue;
            }
            try {
                ByteBuffer mapped = sstMappedCache.computeIfAbsent(p, path -> {
                    try (FileChannel ch = FileChannel.open(path, StandardOpenOption.READ)) {
                        long size = ch.size();
                        if (size <= 0 || size > Integer.MAX_VALUE) return null;
                        MappedByteBuffer buf = ch.map(FileChannel.MapMode.READ_ONLY, 0, size);
                        return buf;
                    } catch (IOException e) {
                        return null;
                    }
                });
                if (mapped != null) {
                    byte[] result = SSTable.get(mapped.duplicate(), key);
                    if (result != null) {
                        return result == SSTable.TOMBSTONE ? null : result;
                    }
                } else {
                    byte[] result = SSTable.get(p, key);
                    if (result != null) {
                        return result == SSTable.TOMBSTONE ? null : result;
                    }
                }
            } catch (IOException e) {
                // continue to next file
            }
        }
        return null;
    }

    /**
     * Logical delete key. Thread-safe (same as put).
     */
    public void delete(byte[] key) throws IOException {
        put(key, null);
    }

    /** Called under engineLock.writeLock() from put() or close(). */
    private void flush() throws IOException {
        Path walPath = dataDir.resolve(WAL_FILE);

        // 确保 WAL 中所有缓冲数据都写入磁盘
        wal.forceFlush();
        
        // Create new MemTable and WAL
        MemTable oldMemTable = memTable;
        memTable = new MemTable();
        wal.close();
        Files.deleteIfExists(walPath);
        wal = new WriteAheadLog(walPath);

        // Write SSTable, and build and persist BloomFilter
        Path sstPath = dataDir.resolve(SST_PREFIX + String.format("%06d", nextSstSeq++) + SST_SUFFIX);
        int expectedEntries = Math.max(1, oldMemTable.size());
        BloomFilter filter = new BloomFilter(expectedEntries, BLOOM_FALSE_POSITIVE_RATE);
        SSTable.write(sstPath, oldMemTable.scan(), filter::add);
        try {
            filter.writeTo(Files.newOutputStream(dataDir.resolve(sstPath.getFileName() + ".bf"),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING));
        } catch (IOException e) {
            // writing BF failed does not affect the main data, only this file cannot be accelerated by BF
            
        }
        bloomFilterCache.put(sstPath, filter);
        
        // Refresh file list cache
        refreshSstCache();
        
        // after flush, if the number of SST >= threshold, do one compaction
        maybeCompact();
    }

    /**
     * If the number of SST >= threshold, select the oldest
     * several files to merge into one, delete the old files and generate BF for them.
     */
    private void maybeCompact() throws IOException {
        List<Path> allSst = listSstPathsBySeqAsc();
        if (allSst.size() < COMPACTION_SST_THRESHOLD) {
            return;
        }
        int pick = Math.min(COMPACTION_PICK_COUNT, allSst.size());
        List<Path> toMerge = allSst.subList(0, pick);
        Path outputPath = dataDir.resolve(SST_PREFIX + String.format("%06d", nextSstSeq++) + SST_SUFFIX);

        BloomFilter mergedFilter = new BloomFilter(COMPACTION_BF_EXPECTED_ENTRIES, BLOOM_FALSE_POSITIVE_RATE);
        TieredCompaction.compact(toMerge, outputPath, mergedFilter::add);

        try {
            mergedFilter.writeTo(Files.newOutputStream(dataDir.resolve(outputPath.getFileName() + ".bf"),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING));
        } catch (IOException ignored) {
        }
        bloomFilterCache.put(outputPath, mergedFilter);

        for (Path p : toMerge) {
            bloomFilterCache.remove(p);
            Files.deleteIfExists(p);
            Path bfPath = p.resolveSibling(p.getFileName().toString() + ".bf");
            Files.deleteIfExists(bfPath);
        }
        
        // 刷新文件列表缓存
        refreshSstCache();
    }

    /** list all SST paths, sorted by seq in ascending order (oldest first) */
    private List<Path> listSstPathsBySeqAsc() throws IOException {
        try (Stream<Path> files = Files.list(dataDir)) {
            return files
                    .filter(p -> p.getFileName().toString().startsWith(SST_PREFIX) && p.getFileName().toString().endsWith(SST_SUFFIX))
                    .sorted(Comparator.comparingLong((Path p) -> {
                        String name = p.getFileName().toString();
                        Matcher m = SST_PATTERN.matcher(name);
                        if (m.matches()) {
                            return parseLongFromDigits(m.group(1));
                        }
                        return 0L;
                    }))
                    .collect(Collectors.toList());
        }
    }

    @Override
    public void close() throws IOException {
        engineLock.writeLock().lock();
        try {
            if (memTable.size() > 0) {
                flush();
            }
            wal.close();
        } finally {
            engineLock.writeLock().unlock();
        }
        sstMappedCache.clear();
        long total = totalFilesChecked.get();
        if (total > 0) {
            long skips = bloomFilterSkips.get();
            double skipRate = (skips * 100.0) / total;
            System.out.printf("[Bloom Filter Stats] Files checked: %d, Skipped: %d (%.1f%% reduction in disk I/O)%n", total, skips, skipRate);
        }
    }

    /**
     * Load the BloomFilter for a given SST (first check the cache, then read the .sst.bf file).
     */
    private BloomFilter loadBloomFilter(Path sstPath) {
        return bloomFilterCache.computeIfAbsent(sstPath, p -> {
            Path bfPath = p.resolveSibling(p.getFileName().toString() + ".bf");
            try {
                return BloomFilter.load(bfPath);
            } catch (IOException e) {
                return null;
            }
        });
    }

    /**
     * Parse a positive long value from a sequence of digit characters.
     * Returns 0L if any non-digit character is encountered.
     */
    private static long parseLongFromDigits(CharSequence digits) {
        long value = 0L;
        for (int i = 0; i < digits.length(); i++) {
            char c = digits.charAt(i);
            if (c < '0' || c > '9') {
                return 0L;
            }
            value = value * 10 + (c - '0');
        }
        return value;
    }
}
