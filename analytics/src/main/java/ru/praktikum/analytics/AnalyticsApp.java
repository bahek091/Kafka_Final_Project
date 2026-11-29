package ru.praktikum.analytics;

/**
 * Точка входа аналитической системы (Java-часть, без Spark):
 * <pre>
 *   java -jar analytics.jar loader    — Kafka (второй кластер) -> HDFS, работает постоянно
 *   java -jar analytics.jar publish   — рекомендации из HDFS -> Kafka (топик recommendations)
 * </pre>
 * Расчёт аналитики — отдельная Spark-задача (модуль analytics-spark).
 */
public final class AnalyticsApp {

    private AnalyticsApp() {
    }

    public static void main(String[] args) throws Exception {
        String mode = args.length > 0 ? args[0] : "loader";
        switch (mode) {
            case "loader" -> HdfsLoader.run();
            case "publish" -> RecommendationPublisher.run();
            default -> {
                System.err.println("Неизвестный режим: " + mode + ". Доступны: loader, publish");
                System.exit(2);
            }
        }
    }
}
