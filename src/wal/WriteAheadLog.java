package wal;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;

/**
 * Write-Ahead Log - log before write, for crash recovery
 * 
 * Knowledge points:
 * - Redo Log idea: write log first, then modify memory
 * - Sequential append write, maximize disk sequential I/O
 * - When recovering: replay WAL to rebuild MemTable
 */
public class WriteAheadLog implements AutoCloseable {

    private static final byte TYPE_PUT = 0;
    private static final byte TYPE_DELETE = 1;
    /** buffer size for batch flush */
    private static final int BUFFER_SIZE_BYTES = 256 * 1024;  // 256KB
    private static final int BUFFER_SIZE_RECORDS = 2000;
    /** max single record size for thread-local buffer (key+value < 1MB) */
    private static final int MAX_RECORD_BYTES = 4 + 1 + 4 + 64 * 1024 + 4 + 1024 * 1024;

    private final Path logPath;
    private BufferedOutputStream output;
    private int bufferedRecords;
    private long bufferedBytes;
    private static final ThreadLocal<ByteBuffer> RECORD_BUF = ThreadLocal.withInitial(() -> ByteBuffer.allocate(MAX_RECORD_BYTES));

    public WriteAheadLog(Path logPath) throws IOException {
        this.logPath = logPath;
        this.output = new BufferedOutputStream(
                Files.newOutputStream(logPath, StandardOpenOption.CREATE, StandardOpenOption.APPEND),
                256 * 1024);
        this.bufferedRecords = 0;
        this.bufferedBytes = 0;
    }

    /**
     * Append a Put record
     */
    public void appendPut(byte[] key, byte[] value) throws IOException {
        appendRecord(TYPE_PUT, key, value);
    }

    /**
     * Append a Delete record
     */
    public void appendDelete(byte[] key) throws IOException {
        appendRecord(TYPE_DELETE, key, null);
    }

    private synchronized void appendRecord(byte type, byte[] key, byte[] value) throws IOException {
        // Format: [length:4][type:1][keyLen:4][key][valLen:4][value?]
        int keyLen = key.length;
        int valLen = value == null ? 0 : value.length;
        int totalLen = 1 + 4 + keyLen + 4 + valLen;
        int recordSize = 4 + totalLen;

        ByteBuffer buf = RECORD_BUF.get();
        if (buf.capacity() < recordSize) {
            buf = ByteBuffer.allocate(recordSize);
            RECORD_BUF.set(buf);
        }
        buf.clear();
        buf.putInt(totalLen);
        buf.put(type);
        buf.putInt(keyLen);
        buf.put(key);
        buf.putInt(valLen);
        if (value != null) {
            buf.put(value);
        }
        output.write(buf.array(), 0, recordSize);

        bufferedRecords++;
        bufferedBytes += recordSize;

        if (bufferedBytes >= BUFFER_SIZE_BYTES || bufferedRecords >= BUFFER_SIZE_RECORDS) {
            output.flush();
            bufferedRecords = 0;
            bufferedBytes = 0;
        }
    }
    
    /** Force flush the buffer to disk (used before MemTable flush). Thread-safe. */
    public synchronized void forceFlush() throws IOException {
        if (output != null) {
            output.flush();
            bufferedRecords = 0;
            bufferedBytes = 0;
        }
    }

    /**
     * Recover from WAL, call handler for each record
     */
    public static void recover(Path logPath, RecordHandler handler) throws IOException {
        if (!Files.exists(logPath)) return;
        try (InputStream in = Files.newInputStream(logPath)) {
            byte[] lenBuf = new byte[4];
            while (in.read(lenBuf) == 4) {
                int totalLen = ByteBuffer.wrap(lenBuf).getInt();
                byte[] record = new byte[totalLen];
                int read = 0;
                while (read < totalLen) {
                    int n = in.read(record, read, totalLen - read);
                    if (n <= 0) break;
                    read += n;
                }
                if (read < totalLen) break;

                byte type = record[0];
                int keyLen = ByteBuffer.wrap(record, 1, 4).getInt();
                byte[] key = new byte[keyLen];
                System.arraycopy(record, 5, key, 0, keyLen);
                int valLen = ByteBuffer.wrap(record, 5 + keyLen, 4).getInt();
                byte[] value = valLen > 0 ? new byte[valLen] : null;
                if (value != null) {
                    System.arraycopy(record, 9 + keyLen, value, 0, valLen);
                }

                if (type == TYPE_PUT) {
                    handler.put(key, value);
                } else {
                    handler.delete(key);
                }
            }
        }
    }

    public interface RecordHandler {
        void put(byte[] key, byte[] value);
        void delete(byte[] key);
    }

    @Override
    public void close() throws IOException {
        if (output != null) {
            output.flush();  // ensure all data is written
            output.close();
            output = null;
        }
    }
}
