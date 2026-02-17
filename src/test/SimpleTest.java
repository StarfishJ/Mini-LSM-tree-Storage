package test;

import engine.LsmEngine;

import java.io.IOException;

public class SimpleTest {
    public static void main(String[] args) throws IOException {
        String dataDir = "./test_data";
        try (LsmEngine engine = new LsmEngine(dataDir)) {
            System.out.println("=== 简单测试 ===");
            
            // 写入几个 key
            engine.put("key1".getBytes(), "value1".getBytes());
            engine.put("key2".getBytes(), "value2".getBytes());
            System.out.println("写入完成");
            
            // 读取
            byte[] v1 = engine.get("key1".getBytes());
            byte[] v2 = engine.get("key2".getBytes());
            System.out.println("key1 = " + (v1 != null ? new String(v1) : "null"));
            System.out.println("key2 = " + (v2 != null ? new String(v2) : "null"));
            
            // 删除
            engine.delete("key1".getBytes());
            byte[] v1AfterDelete = engine.get("key1".getBytes());
            System.out.println("删除 key1 后: " + (v1AfterDelete != null ? new String(v1AfterDelete) : "null"));
        }
        System.out.println("测试完成");
    }
}
