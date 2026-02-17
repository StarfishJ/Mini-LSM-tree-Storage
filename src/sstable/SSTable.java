package sstable;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Consumer;
import memtable.MemTable;

/**
 * SSTable - Sorted String Table
 *
 * Format: data blocks, then sparse index at end.
 * Data: [keyLen:4][key][valueLen:4][value] per entry. valueLen=0 = tombstone.
 * Index: every INDEX_INTERVAL entries we record (key, fileOffset). At end: [indexSize:4][N:4][keyLen,key,offset8]...
 */
public class SSTable {

    /** Every this many entries we add an index entry (sparse index). */
    private static final int INDEX_INTERVAL = 64;

    /**
     * Write MemTable entries to an SSTable file.
     */
    public static void write(Path path, Iterator<MemTable.Entry> entries) throws IOException {
        write(path, entries, null);
    }

    /**
     * Write MemTable entries to an SSTable file, and optional keyConsumer (e.g. for BloomFilter).
     * Appends a sparse index at the end for fast get().
     */
    public static void write(Path path, Iterator<MemTable.Entry> entries, Consumer<byte[]> keyConsumer) throws IOException {
        List<IndexEntry> index = new ArrayList<>();
        try (FileOutputStream fos = new FileOutputStream(path.toFile());
             BufferedOutputStream out = new BufferedOutputStream(fos, 64 * 1024)) {
            FileChannel channel = fos.getChannel();
            int count = 0;
            while (entries.hasNext()) {
                MemTable.Entry e = entries.next();
                long offset = channel.position();
                if (keyConsumer != null) {
                    keyConsumer.accept(e.key);
                }
                int keyLen = e.key.length;
                int valLen = e.value == null ? 0 : e.value.length;
                ByteBuffer buf = ByteBuffer.allocate(4 + keyLen + 4 + valLen);
                buf.putInt(keyLen);
                buf.put(e.key);
                buf.putInt(valLen);
                if (e.value != null) {
                    buf.put(e.value);
                }
                out.write(buf.array());
                if (count % INDEX_INTERVAL == 0) {
                    index.add(new IndexEntry(e.key, offset));
                }
                count++;
            }
            out.flush();
            // Index at end: [N:4][keyLen:4][key][offset:8]... then [indexByteSize:4]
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
    }

    private static final class IndexEntry {
        final byte[] key;
        final long offset;
        IndexEntry(byte[] key, long offset) {
            this.key = key;
            this.offset = offset;
        }
    }

    /** Special return: key found but tombstone (deleted). */
    public static final byte[] TOMBSTONE = new byte[0];

    /**
     * Get value by key. Uses sparse index to seek to the right block, then scans only that block.
     */
    public static byte[] get(Path path, byte[] targetKey) throws IOException {
        if (!Files.exists(path)) return null;

        long fileSize = Files.size(path);
        if (fileSize < 4) return null;

        // Read index size from end
        byte[] last4 = new byte[4];
        try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "r")) {
            raf.seek(fileSize - 4);
            raf.readFully(last4);
        }
        int indexByteSize = ByteBuffer.wrap(last4).getInt();
        if (indexByteSize <= 0 || indexByteSize > fileSize - 4) {
            return getLegacy(path, targetKey);  // old format without index
        }

        byte[] indexBytes = new byte[indexByteSize];
        try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "r")) {
            raf.seek(fileSize - 4 - indexByteSize);
            raf.readFully(indexBytes);
        }

        ByteBuffer idx = ByteBuffer.wrap(indexBytes);
        int n = idx.getInt();
        if (n <= 0 || n > 500_000) return getLegacy(path, targetKey);  // no index or invalid (e.g. compaction output)

        // Index entries: keyLen, key, offset
        long[] offsets = new long[n + 1];
        byte[][] keys = new byte[n][];
        int pos = 4;
        for (int i = 0; i < n; i++) {
            if (pos + 4 > indexBytes.length) break;
            int keyLen = ByteBuffer.wrap(indexBytes, pos, 4).getInt();
            pos += 4;
            keys[i] = new byte[keyLen];
            System.arraycopy(indexBytes, pos, keys[i], 0, keyLen);
            pos += keyLen;
            if (pos + 8 > indexBytes.length) break;
            offsets[i] = ByteBuffer.wrap(indexBytes, pos, 8).getLong();
            pos += 8;
        }
        long dataEnd = fileSize - 4 - indexByteSize;
        offsets[n] = dataEnd;

        // Binary search: largest i such that keys[i] <= targetKey
        int lo = 0, hi = n - 1;
        int block = 0;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int cmp = compareBytes(keys[mid], targetKey);
            if (cmp <= 0) {
                block = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }

        long startOffset = offsets[block];
        long endOffset = offsets[block + 1];

        try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "r")) {
            raf.seek(startOffset);
            byte[] lenBuf = new byte[4];
            while (raf.getFilePointer() < endOffset && raf.read(lenBuf) == 4) {
                int keyLen = ByteBuffer.wrap(lenBuf).getInt();
                byte[] key = new byte[keyLen];
                raf.readFully(key);
                if (raf.read(lenBuf) != 4) break;
                int valLen = ByteBuffer.wrap(lenBuf).getInt();

                int cmp = compareBytes(key, targetKey);
                if (cmp == 0) {
                    if (valLen == 0) return TOMBSTONE;
                    byte[] value = new byte[valLen];
                    raf.readFully(value);
                    return value;
                }
                if (cmp > 0) return null;
                raf.seek(raf.getFilePointer() + valLen);
            }
        }
        return null;
    }

    /**
     * Get value by key using an already-open channel (avoids open/close per get).
     * Caller must synchronize on channel if used from multiple threads.
     */
    public static byte[] get(FileChannel channel, byte[] targetKey) throws IOException {
        long fileSize = channel.size();
        if (fileSize < 4) return null;

        ByteBuffer last4 = ByteBuffer.allocate(4);
        synchronized (channel) {
            channel.position(fileSize - 4);
            do {
                if (channel.read(last4) < 0) return null;
            } while (last4.hasRemaining());
        }
        last4.flip();
        int indexByteSize = last4.getInt();
        if (indexByteSize <= 0 || indexByteSize > fileSize - 4) {
            return getLegacy(channel, targetKey);
        }

        ByteBuffer indexBytes = ByteBuffer.allocate(indexByteSize);
        synchronized (channel) {
            channel.position(fileSize - 4 - indexByteSize);
            do {
                if (channel.read(indexBytes) < 0) return null;
            } while (indexBytes.hasRemaining());
        }
        indexBytes.flip();
        byte[] indexArr = new byte[indexByteSize];
        indexBytes.get(indexArr);

        ByteBuffer idx = ByteBuffer.wrap(indexArr);
        int n = idx.getInt();
        if (n <= 0 || n > 500_000) return getLegacy(channel, targetKey);

        long[] offsets = new long[n + 1];
        byte[][] keys = new byte[n][];
        int pos = 4;
        for (int i = 0; i < n; i++) {
            if (pos + 4 > indexArr.length) break;
            int keyLen = ByteBuffer.wrap(indexArr, pos, 4).getInt();
            pos += 4;
            keys[i] = new byte[keyLen];
            System.arraycopy(indexArr, pos, keys[i], 0, keyLen);
            pos += keyLen;
            if (pos + 8 > indexArr.length) break;
            offsets[i] = ByteBuffer.wrap(indexArr, pos, 8).getLong();
            pos += 8;
        }
        long dataEnd = fileSize - 4 - indexByteSize;
        offsets[n] = dataEnd;

        int lo = 0, hi = n - 1;
        int block = 0;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int cmp = compareBytes(keys[mid], targetKey);
            if (cmp <= 0) {
                block = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }

        long startOffset = offsets[block];
        long endOffset = offsets[block + 1];

        synchronized (channel) {
            channel.position(startOffset);
            ByteBuffer lenBuf = ByteBuffer.allocate(4);
            while (channel.position() < endOffset) {
                lenBuf.clear();
                int r = channel.read(lenBuf);
                if (r < 4) break;
                lenBuf.flip();
                int keyLen = lenBuf.getInt();
                byte[] key = new byte[keyLen];
                ByteBuffer keyBuf = ByteBuffer.wrap(key);
                while (keyBuf.hasRemaining()) {
                    if (channel.read(keyBuf) < 0) return null;
                }
                lenBuf.clear();
                if (channel.read(lenBuf) < 4) break;
                lenBuf.flip();
                int valLen = lenBuf.getInt();

                int cmp = compareBytes(key, targetKey);
                if (cmp == 0) {
                    if (valLen == 0) return TOMBSTONE;
                    byte[] value = new byte[valLen];
                    ByteBuffer valBuf = ByteBuffer.wrap(value);
                    while (valBuf.hasRemaining()) {
                        if (channel.read(valBuf) < 0) return null;
                    }
                    return value;
                }
                if (cmp > 0) return null;
                channel.position(channel.position() + valLen);
            }
        }
        return null;
    }

    /**
     * Get by key using a full-file ByteBuffer (e.g. MappedByteBuffer.duplicate()).
     * No synchronization; safe for concurrent reads when each thread uses its own duplicate.
     */
    public static byte[] get(ByteBuffer view, byte[] targetKey) {
        int fileSize = view.capacity();
        if (fileSize < 4) return null;

        int indexByteSize = view.getInt(fileSize - 4);
        if (indexByteSize <= 0 || indexByteSize > fileSize - 4) {
            return getLegacyFromBuffer(view, targetKey);
        }

        int indexStart = fileSize - 4 - indexByteSize;
        int n = view.getInt(indexStart);
        if (n <= 0 || n > 500_000) return getLegacyFromBuffer(view, targetKey);

        long[] offsets = new long[n + 1];
        byte[][] keys = new byte[n][];
        int pos = indexStart + 4;
        for (int i = 0; i < n; i++) {
            if (pos + 4 > fileSize - 4) break;
            int keyLen = view.getInt(pos);
            pos += 4;
            keys[i] = new byte[keyLen];
            view.position(pos);
            view.get(keys[i]);
            pos += keyLen;
            if (pos + 8 > fileSize - 4) break;
            offsets[i] = view.getLong(pos);
            pos += 8;
        }
        long dataEnd = indexStart;
        offsets[n] = dataEnd;

        int lo = 0, hi = n - 1;
        int block = 0;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int cmp = compareBytes(keys[mid], targetKey);
            if (cmp <= 0) {
                block = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }

        int startOffset = (int) offsets[block];
        int endOffset = (int) offsets[block + 1];

        view.position(startOffset);
        while (view.position() < endOffset) {
            if (view.remaining() < 4) break;
            int keyLen = view.getInt();
            if (view.remaining() < keyLen + 4) break;
            byte[] key = new byte[keyLen];
            view.get(key);
            int valLen = view.getInt();
            int cmp = compareBytes(key, targetKey);
            if (cmp == 0) {
                if (valLen == 0) return TOMBSTONE;
                if (view.remaining() < valLen) break;
                byte[] value = new byte[valLen];
                view.get(value);
                return value;
            }
            if (cmp > 0) return null;
            view.position(view.position() + valLen);
        }
        return null;
    }

    /** Legacy full-scan on a ByteBuffer (no index). */
    private static byte[] getLegacyFromBuffer(ByteBuffer view, byte[] targetKey) {
        int fileSize = view.capacity();
        view.position(0);
        while (view.position() < fileSize) {
            if (view.remaining() < 4) break;
            int keyLen = view.getInt();
            if (view.remaining() < keyLen + 4) break;
            byte[] key = new byte[keyLen];
            view.get(key);
            int valLen = view.getInt();
            if (view.remaining() < valLen) break;
            int cmp = compareBytes(key, targetKey);
            if (cmp == 0) {
                if (valLen == 0) return TOMBSTONE;
                byte[] value = new byte[valLen];
                view.get(value);
                return value;
            }
            if (cmp > 0) return null;
            view.position(view.position() + valLen);
        }
        return null;
    }

    /** Legacy full-scan get using an open channel (no index). */
    private static byte[] getLegacy(FileChannel channel, byte[] targetKey) throws IOException {
        long fileSize = channel.size();
        ByteBuffer lenBuf = ByteBuffer.allocate(4);
        synchronized (channel) {
            channel.position(0);
            while (channel.position() < fileSize) {
                lenBuf.clear();
                if (channel.read(lenBuf) < 4) break;
                lenBuf.flip();
                int keyLen = lenBuf.getInt();
                byte[] key = new byte[keyLen];
                ByteBuffer keyBuf = ByteBuffer.wrap(key);
                while (keyBuf.hasRemaining()) {
                    if (channel.read(keyBuf) < 0) return null;
                }
                lenBuf.clear();
                if (channel.read(lenBuf) < 4) break;
                lenBuf.flip();
                int valLen = lenBuf.getInt();
                int cmp = compareBytes(key, targetKey);
                if (cmp == 0) {
                    if (valLen == 0) return TOMBSTONE;
                    byte[] value = new byte[valLen];
                    ByteBuffer valBuf = ByteBuffer.wrap(value);
                    while (valBuf.hasRemaining()) {
                        if (channel.read(valBuf) < 0) return null;
                    }
                    return value;
                }
                if (cmp > 0) return null;
                channel.position(channel.position() + valLen);
            }
        }
        return null;
    }

    /** Legacy full-scan get for files without index (e.g. from older runs). */
    private static byte[] getLegacy(Path path, byte[] targetKey) throws IOException {
        try (InputStream in = Files.newInputStream(path)) {
            byte[] lenBuf = new byte[4];
            while (in.read(lenBuf) == 4) {
                int keyLen = ByteBuffer.wrap(lenBuf).getInt();
                byte[] key = new byte[keyLen];
                int kr = 0;
                while (kr < keyLen) {
                    int n = in.read(key, kr, keyLen - kr);
                    if (n <= 0) return null;
                    kr += n;
                }
                if (in.read(lenBuf) != 4) return null;
                int valLen = ByteBuffer.wrap(lenBuf).getInt();
                int cmp = compareBytes(key, targetKey);
                if (cmp == 0) {
                    if (valLen == 0) return TOMBSTONE;
                    byte[] value = new byte[valLen];
                    int vr = 0;
                    while (vr < valLen) {
                        int n = in.read(value, vr, valLen - vr);
                        if (n <= 0) return null;
                        vr += n;
                    }
                    return value;
                }
                if (cmp > 0) return null;
                long skipped = in.skip(valLen);
                if (skipped < valLen) return null;
            }
        }
        return null;
    }

    private static int compareBytes(byte[] a, byte[] b) {
        int n = Math.min(a.length, b.length);
        for (int i = 0; i < n; i++) {
            int cmp = Byte.compare(a[i], b[i]);
            if (cmp != 0) return cmp;
        }
        return a.length - b.length;
    }
}
