package ru.praktikum.analytics;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

/**
 * Подключение к HDFS и структура каталогов Data Lake:
 * <pre>
 *   /data/raw/&lt;topic&gt;/dt=YYYY-MM-DD/part-*.jsonl     — сырые данные из Kafka (одна запись на строку)
 *   /data/analytics/...                               — результаты Spark
 *   /data/analytics/recommendations/part-*.json       — рекомендации для публикации в Kafka
 * </pre>
 */
public final class Hdfs {

    public static final String RAW_DIR = "/data/raw";
    public static final String RECOMMENDATIONS_DIR = "/data/analytics/recommendations";

    private Hdfs() {
    }

    public static FileSystem connect() throws IOException {
        String url = System.getenv().getOrDefault("HDFS_URL", "hdfs://namenode:9000");
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", url);
        // В кластере один datanode, поэтому по умолчанию одна реплика блока
        conf.set("dfs.replication", System.getenv().getOrDefault("HDFS_REPLICATION", "1"));
        return FileSystem.get(URI.create(url), conf);
    }

    /** Новый файл для партии записей топика; дата партиции — по UTC. */
    public static Path rawFile(String topic, Instant now) {
        String date = now.atOffset(ZoneOffset.UTC).toLocalDate().toString();
        String name = "part-" + now.toEpochMilli() + "-" + UUID.randomUUID().toString().substring(0, 8) + ".jsonl";
        return new Path(RAW_DIR + "/" + topic + "/dt=" + date + "/" + name);
    }
}
