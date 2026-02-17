package memtable;

import java.util.Comparator;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Lock-free concurrent skip list for MemTable.
 * Multiple threads can insert (put) concurrently via CAS on forward pointers;
 * get/contains/iteration are lock-free reads. Level and size use atomics.
 * (Remove is not lock-free; MemTable uses put tombstone instead of remove.)
 */
public class SkipList<K, V> {

    private static final int MAX_LEVEL = 16;
    private final Comparator<K> comparator;
    private final Node<K, V> head;
    private final AtomicInteger level;
    private final AtomicInteger size;

    public SkipList(Comparator<K> comparator) {
        this.comparator = comparator;
        this.head = new Node<>(null, null, MAX_LEVEL);
        this.level = new AtomicInteger(0);
        this.size = new AtomicInteger(0);
    }

    public V get(K key) {
        Node<K, V> x = head;
        for (int i = level.get(); i >= 0; i--) {
            Node<K, V> next;
            while ((next = x.forward.get(i)) != null && comparator.compare(next.key, key) < 0) {
                x = next;
            }
        }
        x = x.forward.get(0);
        if (x != null && comparator.compare(x.key, key) == 0) {
            return x.value;
        }
        return null;
    }

    public boolean contains(K key) {
        Node<K, V> x = head;
        for (int i = level.get(); i >= 0; i--) {
            Node<K, V> next;
            while ((next = x.forward.get(i)) != null && comparator.compare(next.key, key) < 0) {
                x = next;
            }
        }
        x = x.forward.get(0);
        return x != null && comparator.compare(x.key, key) == 0;
    }

    /**
     * Lock-free insert (or update). Concurrent with other put() and with get()/iterator().
     */
    @SuppressWarnings("unchecked")
    public void put(K key, V value) {
        Node<K, V>[] update = (Node<K, V>[]) new Node[MAX_LEVEL + 1];

        while (true) {
            Node<K, V> x = head;
            int currentLevel = level.get();
            for (int i = currentLevel; i >= 0; i--) {
                Node<K, V> next;
                while ((next = x.forward.get(i)) != null && comparator.compare(next.key, key) < 0) {
                    x = next;
                }
                update[i] = x;
            }
            Node<K, V> next = x.forward.get(0);

            if (next != null && comparator.compare(next.key, key) == 0) {
                next.value = value;
                return;
            }

            int lv = randomLevel();
            if (lv > currentLevel) {
                for (int i = currentLevel + 1; i <= lv; i++) {
                    update[i] = head;
                }
                if (!level.compareAndSet(currentLevel, lv)) {
                    continue;
                }
            }

            Node<K, V> newNode = new Node<>(key, value, lv);
            for (int i = 0; i <= lv; i++) {
                newNode.forward.set(i, update[i].forward.get(i));
            }

            if (!update[0].forward.compareAndSet(0, newNode.forward.get(0), newNode)) {
                continue;
            }
            for (int i = 1; i <= lv; i++) {
                while (!update[i].forward.compareAndSet(i, newNode.forward.get(i), newNode)) {
                    // CAS failed: another thread inserted; relink and retry this level
                    Node<K, V> n;
                    while ((n = update[i].forward.get(i)) != null && comparator.compare(n.key, key) < 0) {
                        update[i] = n;
                    }
                    newNode.forward.set(i, update[i].forward.get(i));
                }
            }
            size.incrementAndGet();
            return;
        }
    }

    /**
     * Remove key. Not lock-free; use only when no concurrent puts (e.g. not used by MemTable).
     */
    @SuppressWarnings("unchecked")
    public synchronized boolean remove(K key) {
        Node<K, V>[] update = (Node<K, V>[]) new Node[MAX_LEVEL + 1];
        Node<K, V> x = head;
        for (int i = level.get(); i >= 0; i--) {
            Node<K, V> next;
            while ((next = x.forward.get(i)) != null && comparator.compare(next.key, key) < 0) {
                x = next;
            }
            update[i] = x;
        }
        x = x.forward.get(0);
        if (x == null || comparator.compare(x.key, key) != 0) {
            return false;
        }
        for (int i = 0; i <= level.get(); i++) {
            if (update[i].forward.get(i) != x) {
                break;
            }
            update[i].forward.set(i, x.forward.get(i));
        }
        int l = level.get();
        while (l > 0 && head.forward.get(l) == null) {
            l--;
            level.set(l);
        }
        size.decrementAndGet();
        return true;
    }

    public Iterator<Node<K, V>> iterator() {
        return new Iterator<Node<K, V>>() {
            private Node<K, V> current = head.forward.get(0);

            @Override
            public boolean hasNext() {
                return current != null;
            }

            @Override
            public Node<K, V> next() {
                if (current == null) {
                    throw new NoSuchElementException();
                }
                Node<K, V> node = current;
                current = current.forward.get(0);
                return node;
            }
        };
    }

    public int size() {
        return size.get();
    }

    private static int randomLevel() {
        int lv = 0;
        while (lv < MAX_LEVEL && ThreadLocalRandom.current().nextDouble() < 0.5) {
            lv++;
        }
        return lv;
    }

    @SuppressWarnings("unchecked")
    public static final class Node<K, V> {
        final K key;
        volatile V value;
        final AtomicReferenceArray<Node<K, V>> forward;

        Node(K key, V value, int level) {
            this.key = key;
            this.value = value;
            this.forward = new AtomicReferenceArray(level + 1);
        }
    }
}
