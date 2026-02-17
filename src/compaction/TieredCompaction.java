package compaction;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.function.Consumer;
import memtable.MemTable;

/**
 * Tiered Compaction strategy implementation
 * <p>
 * Merge multiple SSTable Runs in the same level into a larger Run, 
 * usually pushed down to the next level.
 * This implementation implements a generic multi-way merge logic:
 * - Input: A list of SST files written using {@code SSTable.write} (sorted by key).
 * - Output: A new SST file with sparse index at end (same format as SSTable for fast get()).
 */
public class TieredCompaction {

    private static final int INDEX_INTERVAL = 64;  // same as SSTable for sparse index

    /**
     * Merge multiple SSTable files in the same level into a new SSTable.
     *
     * @param inputFiles A list of SSTable paths (ordered from oldest to newest for version resolution).
     * @param outputFile The path of the new SSTable file (will be overwritten if it exists).
     */
    public static void compact(List<Path> inputFiles, Path outputFile) throws IOException {
        compact(inputFiles, outputFile, null);
    }

    /**
     * Same as {@link #compact(List, Path)}, with an optional callback for each key written (e.g. to build a BloomFilter).
     *
     * @param keyConsumer Called with each key when it is written to the output; may be null.
     */
    public static void compact(List<Path> inputFiles, Path outputFile, Consumer<byte[]> keyConsumer) throws IOException {
        if (inputFiles == null || inputFiles.isEmpty()) {
            return;
        }

        // open all input files in sequential order
        List<SSTableIterator> iters = new ArrayList<>(inputFiles.size());
        try {
            for (int i = 0; i < inputFiles.size(); i++) {
                Path path = inputFiles.get(i);
                if (!Files.exists(path)) {
                    continue;
                }
                SSTableIterator it = new SSTableIterator(path, i);
                if (it.hasNext()) {
                    iters.add(it);
                } else {
                    it.close();
                }
            }

            if (iters.isEmpty()) {
                return;
            }

            // min heap, sorted by key in ascending order; if key is the same, then sorted by fileIndex in ascending order (old files first, new files last)
            PriorityQueue<SSTEntry> heap = new PriorityQueue<>(Comparator.comparing((SSTEntry e) -> e.key, TieredCompaction::compareBytes)
                    .thenComparingInt(e -> e.fileIndex));

            for (SSTableIterator it : iters) {
                MemTable.Entry e = it.current();
                if (e != null) {
                    heap.add(new SSTEntry(e.key, e.value, it.fileIndex, it));
                }
            }

            List<IndexEntry> index = new ArrayList<>();
            long dataOffset = 0;

            try (java.io.FileOutputStream fos = new java.io.FileOutputStream(outputFile.toFile());
                 java.io.BufferedOutputStream out = new java.io.BufferedOutputStream(fos, 64 * 1024)) {

                ByteBuffer headerBuf;
                int entryCount = 0;

                while (!heap.isEmpty()) {
                    SSTEntry first = heap.poll();
                    byte[] key = first.key;

                    List<SSTEntry> sameKeyEntries = new ArrayList<>();
                    sameKeyEntries.add(first);

                    while (!heap.isEmpty()) {
                        SSTEntry peek = heap.peek();
                        if (compareBytes(peek.key, key) != 0) break;
                        sameKeyEntries.add(heap.poll());
                    }

                    SSTEntry newest = first;
                    for (SSTEntry e : sameKeyEntries) {
                        if (e.fileIndex >= newest.fileIndex) newest = e;
                    }

                    if (newest.value != null) {
                        if (keyConsumer != null) keyConsumer.accept(newest.key);
                        int keyLen = newest.key.length;
                        int valLen = newest.value.length;
                        int recordLen = 4 + keyLen + 4 + valLen;
                        headerBuf = ByteBuffer.allocate(recordLen);
                        headerBuf.putInt(keyLen);
                        headerBuf.put(newest.key);
                        headerBuf.putInt(valLen);
                        headerBuf.put(newest.value);
                        out.write(headerBuf.array());
                        if (entryCount % INDEX_INTERVAL == 0) {
                            index.add(new IndexEntry(newest.key, dataOffset));
                        }
                        entryCount++;
                        dataOffset += recordLen;
                    }

                    for (SSTEntry e : sameKeyEntries) {
                        SSTableIterator it = e.owner;
                        if (it.advance()) {
                            MemTable.Entry next = it.current();
                            if (next != null) {
                                heap.add(new SSTEntry(next.key, next.value, it.fileIndex, it));
                            }
                        }
                    }
                }

                out.flush();
                // Append sparse index: [N:4][keyLen,key,offset8]... then [indexByteSize:4]
                ByteArrayOutputStream indexOut = new ByteArrayOutputStream();
                DataOutputStream dos = new DataOutputStream(indexOut);
                dos.writeInt(index.size());
                for (IndexEntry ie : index) {
                    dos.writeInt(ie.key.length);
                    dos.write(ie.key);
                    dos.writeLong(ie.offset);
                }
                byte[] indexBytes = indexOut.toByteArray();
                out.write(indexBytes);
                out.write(ByteBuffer.allocate(4).putInt(indexBytes.length).array());
                out.flush();
            }
        } finally {
            // ensure all iterators are closed
            for (SSTableIterator it : iters) {
                try {
                    it.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    private static final class IndexEntry {
        final byte[] key;
        final long offset;
        IndexEntry(byte[] key, long offset) {
            this.key = key;
            this.offset = offset;
        }
    }

    /**
     * Iterator to read key-value pairs in SSTable format sequentially.
     * Uses {@link MemTable.Entry} as a generic key/value container, value is null means tombstone.
     */
    private static final class SSTableIterator implements AutoCloseable {
        private final InputStream in;
        private final byte[] lenBuf = new byte[4];
        private MemTable.Entry current;
        private boolean eof;
        private final int fileIndex;

        SSTableIterator(Path path, int fileIndex) throws IOException {
            this.in = Files.newInputStream(path);
            this.fileIndex = fileIndex;
            advance();
        }

        MemTable.Entry current() {
            return current;
        }

        boolean hasNext() {
            return !eof && current != null;
        }

        /**
         * Advance to the next entry.
         *
         * @return true if successfully advanced to a valid entry, false if reached EOF.
         */
        boolean advance() throws IOException {
            if (eof) {
                current = null;
                return false;
            }

            int read = in.read(lenBuf);
            if (read != 4) {
                eof = true;
                current = null;
                return false;
            }

            int keyLen = ByteBuffer.wrap(lenBuf).getInt();
            if (keyLen < 0) {
                eof = true;
                current = null;
                return false;
            }

            byte[] key = new byte[keyLen];
            int kr = 0;
            while (kr < keyLen) {
                int n = in.read(key, kr, keyLen - kr);
                if (n <= 0) {
                    eof = true;
                    current = null;
                    return false;
                }
                kr += n;
            }

            if (in.read(lenBuf) != 4) {
                eof = true;
                current = null;
                return false;
            }
            int valLen = ByteBuffer.wrap(lenBuf).getInt();
            if (valLen < 0) {
                eof = true;
                current = null;
                return false;
            }

            byte[] value = null;
            if (valLen > 0) {
                value = new byte[valLen];
                int vr = 0;
                while (vr < valLen) {
                    int n = in.read(value, vr, valLen - vr);
                    if (n <= 0) {
                        eof = true;
                        current = null;
                        return false;
                    }
                    vr += n;
                }
            }

            current = new MemTable.Entry(key, value);
            return true;
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }

    /**
     * Compare byte arrays lexicographically (consistent with MemTable / SSTable implementation).
     */
    private static int compareBytes(byte[] a, byte[] b) {
        int n = Math.min(a.length, b.length);
        for (int i = 0; i < n; i++) {
            int cmp = Byte.compare(a[i], b[i]);
            if (cmp != 0) return cmp;
        }
        return a.length - b.length;
    }

    /**
     * Entry structure in the heap: contains key/value, file index from which the entry comes, and the iterator it belongs to.
     */
    private static final class SSTEntry {
        final byte[] key;
        final byte[] value;
        final int fileIndex;
        final SSTableIterator owner;

        SSTEntry(byte[] key, byte[] value, int fileIndex, SSTableIterator owner) {
            this.key = key;
            this.value = value;
            this.fileIndex = fileIndex;
            this.owner = owner;
        }
    }
}
