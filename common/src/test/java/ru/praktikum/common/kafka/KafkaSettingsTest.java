package ru.praktikum.common.kafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class KafkaSettingsTest {

    @Test
    void sslWithClientCertificate() {
        Properties props = KafkaSettings.from(Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9093",
                "KAFKA_SSL_CA_LOCATION", "/certs/ca.crt",
                "KAFKA_SSL_KEYSTORE_LOCATION", "/certs/shop-api.p12",
                "KAFKA_SSL_KEYSTORE_PASSWORD", "secret"), "KAFKA_", null).toProperties();

        assertEquals("kafka-1:9093", props.get("bootstrap.servers"));
        assertEquals("SSL", props.get("security.protocol"));
        assertEquals("PEM", props.get("ssl.truststore.type"));
        assertEquals("/certs/ca.crt", props.get("ssl.truststore.location"));
        assertEquals("/certs/shop-api.p12", props.get("ssl.keystore.location"));
        assertEquals("secret", props.get("ssl.keystore.password"));
        assertFalse(props.containsKey("ssl.key.password"));
    }

    @Test
    void customPrefixForMirrorCluster() {
        Properties props = KafkaSettings.from(Map.of(
                "KAFKA_MIRROR_BOOTSTRAP_SERVERS", "kafka-m1:9093"), "KAFKA_MIRROR_", null).toProperties();

        assertEquals("kafka-m1:9093", props.get("bootstrap.servers"));
    }

    @Test
    void mirrorPrefixHasOwnDefaultBootstrap() {
        Properties props = KafkaSettings.from(Map.of(), KafkaSettings.MIRROR_PREFIX, null).toProperties();

        assertEquals("localhost:19193,localhost:29193,localhost:39193", props.get("bootstrap.servers"));
    }

    @Test
    void clientDefaultsFromCertsDir(@TempDir Path certs) throws Exception {
        Files.writeString(certs.resolve("credentials"), "s3cret\n");

        Properties props = KafkaSettings.from(Map.of("CERTS_DIR", certs.toString()), "KAFKA_", "shop-api")
                .toProperties();

        assertEquals(certs.resolve("ca.crt").toString(), props.get("ssl.truststore.location"));
        assertEquals(certs.resolve("clients").resolve("shop-api.p12").toString(), props.get("ssl.keystore.location"));
        assertEquals("s3cret", props.get("ssl.keystore.password"));
    }

    @Test
    void plaintextHasNoSslSettings() {
        Properties props = KafkaSettings.from(Map.of(
                "KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"), "KAFKA_", null).toProperties();

        assertFalse(props.containsKey("ssl.truststore.location"));
    }
}
