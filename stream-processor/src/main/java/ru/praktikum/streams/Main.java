package ru.praktikum.streams;

import java.util.Arrays;

/**
 * Точка входа:
 * <pre>
 *   java -jar stream-processor.jar filter          — запустить потоковый фильтр (по умолчанию)
 *   java -jar stream-processor.jar banned ...      — управление списком запрещённых товаров
 * </pre>
 */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) throws Exception {
        String mode = args.length > 0 ? args[0] : "filter";
        switch (mode) {
            case "filter" -> FilterApp.run();
            case "banned" -> System.exit(BannedCli.run(Arrays.copyOfRange(args, 1, args.length)));
            default -> {
                System.err.println("Неизвестный режим: " + mode + ". Доступны: filter, banned");
                System.exit(2);
            }
        }
    }
}
