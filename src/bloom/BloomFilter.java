package bloom;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.BitSet;

/**
 * Bloom Filter - 快速判断 key 是否可能存在于集合中
 * 
 * 八股知识点：
 * - 无假阴性：存在的 key 一定通过
 * - 有假阳性：不存在的 key 可能被误判为存在
 * - 节省磁盘 I/O：GET 时先查 BF，不存在则跳过该 SSTable
 */
public class BloomFilter {

    private final BitSet bits;
    private final int numHashFunctions;
    private final int numBits;

    /**
     * @param expectedEntries 预期元素数量
     * @param falsePositiveRate 目标假阳性率，如 0.01 表示 1%
     */
    public BloomFilter(int expectedEntries, double falsePositiveRate) {
        // m = -n * ln(p) / (ln(2))^2
        this.numBits = (int) Math.ceil(-expectedEntries * Math.log(falsePositiveRate) / (Math.log(2) * Math.log(2)));
        this.bits = new BitSet(numBits);
        // k = m/n * ln(2)
        this.numHashFunctions = Math.max(1, (int) Math.round((double) numBits / expectedEntries * Math.log(2)));
    }

    public void add(byte[] key) {
        long hash1 = hash64(key, 0);
        long hash2 = hash64(key, 1);
        for (int i = 0; i < numHashFunctions; i++) {
            long h = hash1 + i * hash2;
            int idx = (int) (Math.abs(h) % numBits);
            bits.set(idx);
        }
    }

    /**
     * 返回 true 表示可能存在，false 表示一定不存在
     */
    public boolean mightContain(byte[] key) {
        long hash1 = hash64(key, 0);
        long hash2 = hash64(key, 1);
        for (int i = 0; i < numHashFunctions; i++) {
            long h = hash1 + i * hash2;
            int idx = (int) (Math.abs(h) % numBits);
            if (!bits.get(idx)) return false;
        }
        return true;
    }

    /**
     * 简单的 64 位哈希（可用 MurmurHash 等替代）
     */
    private long hash64(byte[] key, int seed) {
        long h = seed;
        for (byte b : key) {
            h = 31 * h + (b & 0xFF);
            h ^= h >>> 16;
        }
        return h;
    }

    public int numBits() {
        return numBits;
    }

    public int numHashFunctions() {
        return numHashFunctions;
    }

    /** 序列化到输出流：numBits(4) + numHashFunctions(4) + bit 数组 */
    public void writeTo(OutputStream out) throws IOException {
        DataOutputStream dos = new DataOutputStream(out);
        dos.writeInt(numBits);
        dos.writeInt(numHashFunctions);
        int numBytes = (numBits + 7) / 8;
        byte[] arr = new byte[numBytes];
        for (int i = 0; i < numBits; i++) {
            if (bits.get(i)) {
                arr[i / 8] |= (1 << (i % 8));
            }
        }
        dos.write(arr);
    }

    /** 从输入流反序列化 */
    public static BloomFilter readFrom(InputStream in) throws IOException {
        DataInputStream dis = new DataInputStream(in);
        int numBits = dis.readInt();
        int numHashFunctions = dis.readInt();
        int numBytes = (numBits + 7) / 8;
        byte[] arr = new byte[numBytes];
        int r = dis.read(arr);
        if (r != numBytes) throw new IOException("Bloom filter truncated");
        BitSet bits = new BitSet(numBits);
        for (int i = 0; i < numBits; i++) {
            if ((arr[i / 8] & (1 << (i % 8))) != 0) {
                bits.set(i);
            }
        }
        return new BloomFilter(bits, numHashFunctions, numBits);
    }

    /** 从文件读取（路径为 xxx.sst.bf） */
    public static BloomFilter load(Path path) throws IOException {
        if (!Files.exists(path)) return null;
        try (InputStream in = Files.newInputStream(path)) {
            return readFrom(in);
        }
    }

    private BloomFilter(BitSet bits, int numHashFunctions, int numBits) {
        this.bits = bits;
        this.numHashFunctions = numHashFunctions;
        this.numBits = numBits;
    }
}
