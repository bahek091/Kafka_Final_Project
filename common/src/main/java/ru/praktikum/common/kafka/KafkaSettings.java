package ru.praktikum.common.kafka;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SslConfigs;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

/**
 * Параметры подключения к кластеру Kafka.
 * <p>
 * Значения берутся из переменных окружения с заданным префиксом
 * (по умолчанию {@code KAFKA_}; для второго кластера, например, {@code KAFKA_MIRROR_}):
 * <ul>
 *     <li>{@code <PREFIX>BOOTSTRAP_SERVERS} — адреса брокеров;</li>
 *     <li>{@code <PREFIX>SECURITY_PROTOCOL} — {@code SSL} (по умолчанию) или {@code PLAINTEXT};</li>
 *     <li>{@code <PREFIX>SSL_CA_LOCATION} — корневой сертификат CA в PEM ({@code ca.crt});</li>
 *     <li>{@code <PREFIX>SSL_KEYSTORE_LOCATION} — keystore клиента (mTLS), по нему брокер определяет principal для ACL;</li>
 *     <li>{@code <PREFIX>SSL_KEYSTORE_TYPE} — тип keystore, по умолчанию {@code PKCS12};</li>
 *     <li>{@code <PREFIX>SSL_KEYSTORE_PASSWORD}, {@code <PREFIX>SSL_KEY_PASSWORD} — пароли.</li>
 * </ul>
 */
public record KafkaSettings(
        String bootstrapServers,
        String securityProtocol,
        String caLocation,
        String keystoreLocation,
        String keystoreType,
        String keystorePassword,
        String keyPassword
) {

    public static final String DEFAULT_PREFIX = "KAFKA_";
    /** Префикс переменных для второго (зеркального) кластера. */
    public static final String MIRROR_PREFIX = "KAFKA_MIRROR_";

    public static KafkaSettings fromEnv() {
        return fromEnv(DEFAULT_PREFIX);
    }

    public static KafkaSettings fromEnv(String prefix) {
        return from(System.getenv(), prefix, null);
    }

    /** Основной кластер, клиентский сертификат {@code clientName}. */
    public static KafkaSettings forClient(String clientName) {
        return forClient(clientName, DEFAULT_PREFIX);
    }

    /**
     * Настройки для сервиса {@code clientName}. Если keystore не задан явно через переменные
     * окружения, используется {@code <CERTS_DIR>/clients/<clientName>.p12}, а пароль читается
     * из {@code <CERTS_DIR>/credentials} (оба создаёт {@code certs/generate-certs.sh}).
     * Это позволяет запускать сервисы с хоста без дополнительной настройки.
     */
    public static KafkaSettings forClient(String clientName, String prefix) {
        return from(System.getenv(), prefix, clientName);
    }

    static KafkaSettings from(Map<String, String> env, String prefix, String clientName) {
        String certsDir = env.getOrDefault("CERTS_DIR", "certs");
        String defaultBootstrap = MIRROR_PREFIX.equals(prefix)
                ? "localhost:19193,localhost:29193,localhost:39193"
                : "localhost:19093,localhost:29093,localhost:39093";

        String keystore = env.get(prefix + "SSL_KEYSTORE_LOCATION");
        String password = env.get(prefix + "SSL_KEYSTORE_PASSWORD");
        if (keystore == null && clientName != null) {
            keystore = Path.of(certsDir, "clients", clientName + ".p12").toString();
        }
        if (password == null && clientName != null) {
            password = readCredentials(Path.of(certsDir, "credentials"));
        }

        return new KafkaSettings(
                env.getOrDefault(prefix + "BOOTSTRAP_SERVERS", defaultBootstrap),
                env.getOrDefault(prefix + "SECURITY_PROTOCOL", "SSL"),
                env.getOrDefault(prefix + "SSL_CA_LOCATION", Path.of(certsDir, "ca.crt").toString()),
                keystore,
                env.getOrDefault(prefix + "SSL_KEYSTORE_TYPE", "PKCS12"),
                password,
                env.get(prefix + "SSL_KEY_PASSWORD"));
    }

    private static String readCredentials(Path file) {
        try {
            return Files.exists(file) ? Files.readString(file).trim() : null;
        } catch (IOException e) {
            throw new UncheckedIOException("Не удалось прочитать " + file, e);
        }
    }

    /** Общие свойства подключения (адреса + безопасность) для producer/consumer/admin/streams. */
    public Properties toProperties() {
        Properties props = new Properties();
        props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, securityProtocol);

        if ("SSL".equalsIgnoreCase(securityProtocol)) {
            props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PEM");
            props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, caLocation);
            // Проверка имени хоста брокера по SAN сертификата
            props.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "https");

            if (keystoreLocation != null && !keystoreLocation.isBlank()) {
                props.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, keystoreType);
                props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, keystoreLocation);
                putIfPresent(props, SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, keystorePassword);
                putIfPresent(props, SslConfigs.SSL_KEY_PASSWORD_CONFIG, keyPassword);
            }
        }
        return props;
    }

    private static void putIfPresent(Properties props, String key, String value) {
        if (value != null && !value.isBlank()) {
            props.put(key, value);
        }
    }
}
