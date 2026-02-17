package memtable;

import java.util.Iterator;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MemTable - in-memory mutable sorted K-V store with concurrent reads and concurrent writes.
 * <p>
 * Uses a lock-free skip list (CAS-based insert); multiple threads can put/delete and get
 * concurrently. approximateSize is updated atomically. scan() must only be used on a
 * MemTable that is no longer active (e.g. after engine has swapped it out for flush).
 */
public class MemTable {

    private static final byte[] TOMBSTONE = null;

    private final SkipList<byte[], byte[]> skipList;
    private final AtomicLong approximateBytes = new AtomicLong(0);

    public MemTable() {
        this.skipList = new SkipList<>(this::compareBytes);
    }

    /** Concurrent with other put/get. WAL append is synchronized externally. */
    public void put(byte[] key, byte[] value) {
        skipList.put(key, value == null ? TOMBSTONE : value);
        approximateBytes.addAndGet(key.length + (value == null ? 0 : value.length));
    }

    public byte[] get(byte[] key) {
        byte[] v = skipList.get(key);
        return (v == TOMBSTONE) ? null : v;
    }

    public boolean containsKey(byte[] key) {
        return skipList.contains(key);
    }

    public void delete(byte[] key) {
        put(key, null);
    }

    /**
     * For flush only. Call only on the old MemTable after engine has swapped (single-threaded).
     */
    public Iterator<Entry> scan() {
        return new Iterator<Entry>() {
            private final Iterator<SkipList.Node<byte[], byte[]>> it = skipList.iterator();

            @Override
            public boolean hasNext() {
                return it.hasNext();
            }

            @Override
            public Entry next() {
                SkipList.Node<byte[], byte[]> node = it.next();
                return new Entry(node.key, node.value == TOMBSTONE ? null : node.value);
            }
        };
    }

    public long approximateSize() {
        return approximateBytes.get();
    }

    public int size() {
        return skipList.size();
    }

    private int compareBytes(byte[] a, byte[] b) {
        int n = Math.min(a.length, b.length);
        for (int i = 0; i < n; i++) {
            int cmp = Byte.compare(a[i], b[i]);
            if (cmp != 0) return cmp;
        }
        return a.length - b.length;
    }

    public static class Entry {
        public final byte[] key;
        public final byte[] value;

        public Entry(byte[] key, byte[] value) {
            this.key = key;
            this.value = value;
        }
    }
}
