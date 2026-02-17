package benchmark;

import engine.LsmEngine;
import java.io.InputStream;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Concurrent benchmark. Read parameters from config/benchmark.properties, use default values if missing.
 */
public class Benchmark {

    private static final Path CONFIG_PATH = Paths.get("config", "benchmark.properties");
    private static final int DEFAULT_NUM_KEYS = 1_000_000;
    private static final int DEFAULT_KEY_SIZE = 16;
    private static final int DEFAULT_VALUE_SIZE = 100;
    private static final int DEFAULT_WRITE_THREADS = 4;
    private static final int DEFAULT_READ_THREADS = 4;
    private static final int DEFAULT_READS_PER_THREAD = 50_000;
    private static final int DEFAULT_PROGRESS_INTERVAL_SECONDS = 3;
    private static final Path TEST_DIR = Paths.get("./benchmark_data");

    private static int numKeys;
    private static int keySize;
    private static int valueSize;
    private static int writeThreads;
    private static int readThreads;
    private static int readsPerThread;
    private static int progressIntervalSeconds;

    static {
        loadConfig();
    }

    private static void loadConfig() {
        numKeys = DEFAULT_NUM_KEYS;
        keySize = DEFAULT_KEY_SIZE;
        valueSize = DEFAULT_VALUE_SIZE;
        writeThreads = DEFAULT_WRITE_THREADS;
        readThreads = DEFAULT_READ_THREADS;
        readsPerThread = DEFAULT_READS_PER_THREAD;
        progressIntervalSeconds = DEFAULT_PROGRESS_INTERVAL_SECONDS;
        Properties p = new Properties();
        try (InputStream in = Files.newInputStream(CONFIG_PATH)) {
            p.load(in);
            if (p.containsKey("num_keys")) numKeys = Integer.parseInt(p.getProperty("num_keys").trim());
            if (p.containsKey("key_size")) keySize = Integer.parseInt(p.getProperty("key_size").trim());
            if (p.containsKey("value_size")) valueSize = Integer.parseInt(p.getProperty("value_size").trim());
            if (p.containsKey("write_threads")) writeThreads = Integer.parseInt(p.getProperty("write_threads").trim());
            if (p.containsKey("read_threads")) readThreads = Integer.parseInt(p.getProperty("read_threads").trim());
            if (p.containsKey("reads_per_thread")) readsPerThread = Integer.parseInt(p.getProperty("reads_per_thread").trim());
            if (p.containsKey("progress_interval_seconds")) progressIntervalSeconds = Integer.parseInt(p.getProperty("progress_interval_seconds").trim());
        } catch (Exception e) {
            // use defaults
        }
    }

    public static void main(String[] args) throws Exception {
        if (Files.exists(TEST_DIR)) {
            deleteRecursively(TEST_DIR);
        }
        Files.createDirectories(TEST_DIR);

        System.out.println("=== Mini LSM-Tree Benchmark ===");
        System.out.println("Config: " + CONFIG_PATH + " (or defaults)");
        System.out.println("Keys: " + numKeys + ", KeySize: " + keySize + ", ValueSize: " + valueSize);
        System.out.println();

        try (LsmEngine engine = new LsmEngine(TEST_DIR.toString())) {
            System.out.println("Engine ready. Concurrent benchmark.");
            System.out.println();
            benchmarkConcurrentWrites(engine);
            System.out.println();
            benchmarkConcurrentReads(engine);
        }

        System.out.println();
        System.out.println("Done.");
    }

    private static void benchmarkConcurrentWrites(LsmEngine engine) throws Exception {
        int writesPerThread = numKeys / writeThreads;
        int total = writeThreads * writesPerThread;
        byte[] valueTemplate = new byte[valueSize];
        new Random(42).nextBytes(valueTemplate);

        System.out.println("[1/2] Concurrent write: " + writeThreads + " threads, " + total + " keys...");
        AtomicLong writeCounter = new AtomicLong(0);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(writeThreads);
        long t0 = System.nanoTime();

        ScheduledExecutorService progressExec = null;
        if (progressIntervalSeconds > 0) {
            progressExec = Executors.newSingleThreadScheduledExecutor();
            progressExec.scheduleAtFixedRate(() -> {
                long n = writeCounter.get();
                int pct = total > 0 ? (int) (n * 100 / total) : 0;
                System.out.println("  Writing progress: " + n + "/" + total + " (" + pct + "%)");
            }, progressIntervalSeconds, progressIntervalSeconds, TimeUnit.SECONDS);
        }

        ExecutorService pool = Executors.newFixedThreadPool(writeThreads);
        for (int t = 0; t < writeThreads; t++) {
            final int offset = t * writesPerThread;
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < writesPerThread; i++) {
                        byte[] key = intToKey(offset + i);
                        engine.put(key, valueTemplate);
                        writeCounter.incrementAndGet();
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        done.await();
        if (progressExec != null) {
            progressExec.shutdownNow();
        }
        long elapsed = System.nanoTime() - t0;
        pool.shutdown();
        double writesPerSec = total / (elapsed / 1e9);
        System.out.printf("  Done. Concurrent write throughput: %.0f writes/s (%d threads)%n", writesPerSec, writeThreads);
    }

    private static void benchmarkConcurrentReads(LsmEngine engine) throws Exception {
        Random rand = new Random(456);
        int total = readThreads * readsPerThread;
        System.out.println("[2/2] Concurrent read: " + readThreads + " threads, " + total + " reads...");
        AtomicLong readCounter = new AtomicLong(0);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(readThreads);
        long t0 = System.nanoTime();

        ScheduledExecutorService progressExec = null;
        if (progressIntervalSeconds > 0) {
            progressExec = Executors.newSingleThreadScheduledExecutor();
            progressExec.scheduleAtFixedRate(() -> {
                long n = readCounter.get();
                int pct = total > 0 ? (int) (n * 100 / total) : 0;
                System.out.println("  Reading progress: " + n + "/" + total + " (" + pct + "%)");
            }, progressIntervalSeconds, progressIntervalSeconds, TimeUnit.SECONDS);
        }

        ExecutorService pool = Executors.newFixedThreadPool(readThreads);
        for (int t = 0; t < readThreads; t++) {
            pool.submit(() -> {
                try {
                    start.await();
                    Random r = new Random(rand.nextInt());
                    for (int i = 0; i < readsPerThread; i++) {
                        int k = r.nextInt(numKeys);
                        engine.get(intToKey(k));
                        readCounter.incrementAndGet();
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        done.await();
        if (progressExec != null) {
            progressExec.shutdownNow();
        }
        long elapsed = System.nanoTime() - t0;
        pool.shutdown();
        double readsPerSec = total / (elapsed / 1e9);
        System.out.printf("  Done. Concurrent read throughput: %.0f reads/s (%d threads)%n", readsPerSec, readThreads);
    }

    private static byte[] intToKey(int i) {
        return String.format("%0" + keySize + "d", i).getBytes();
    }

    private static void deleteRecursively(Path path) throws Exception {
        Files.walk(path)
            .sorted(Comparator.reverseOrder())
            .forEach(p -> {
                try { Files.delete(p); } catch (Exception ignored) {}
            });
    }
}
