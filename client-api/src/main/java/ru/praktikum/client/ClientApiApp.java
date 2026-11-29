package ru.praktikum.client;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import ru.praktikum.common.json.JsonSerializer;
import ru.praktikum.common.kafka.KafkaClients;
import ru.praktikum.common.kafka.KafkaSettings;
import ru.praktikum.common.kafka.Topics;
import ru.praktikum.common.model.ClientEvent;
import ru.praktikum.common.model.Product;
import ru.praktikum.common.model.Recommendation;

import java.io.BufferedReader;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * Эмулятор CLIENT API — команды терминала:
 * <pre>
 *   client-api [--user ID] search &lt;название&gt;   — поиск товара по имени
 *   client-api [--user ID] recommend            — персональные рекомендации
 *   client-api [--user ID]                      — интерактивный режим
 * </pre>
 * Каждый запрос отправляется в топик {@value Topics#CLIENT_REQUESTS} основного кластера: оттуда он
 * попадает в аналитику (через второй кластер) и в систему хранения (через Kafka Connect).
 */
public final class ClientApiApp implements AutoCloseable {

    private static final String CLIENT_NAME = "client-api";
    private static final PrintStream out =
            new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);

    private final String userId;
    private final Path storageFile;
    private final KafkaProducer<String, ClientEvent> producer;
    private final RecommendationReader recommendations;

    ClientApiApp(String userId, Path storageFile) {
        this.userId = userId;
        this.storageFile = storageFile;
        this.producer = KafkaClients.producer(KafkaSettings.forClient(CLIENT_NAME), CLIENT_NAME,
                new StringSerializer(), new JsonSerializer<>());
        this.recommendations = new RecommendationReader(
                KafkaSettings.forClient(CLIENT_NAME, KafkaSettings.MIRROR_PREFIX));
    }

    public static void main(String[] args) throws Exception {
        String userId = System.getenv().getOrDefault("CLIENT_USER_ID", "user_001");
        Path storage = Path.of(System.getenv().getOrDefault("STORAGE_FILE", "connect-output/products.jsonl"));

        List<String> rest = new ArrayList<>(Arrays.asList(args));
        int u = rest.indexOf("--user");
        if (u >= 0 && u + 1 < rest.size()) {
            userId = rest.get(u + 1);
            rest.subList(u, u + 2).clear();
        }

        try (ClientApiApp app = new ClientApiApp(userId, storage)) {
            if (rest.isEmpty()) {
                app.interactive();
            } else if (!app.execute(rest)) {
                System.exit(2);
            }
        }
    }

    /** @return false, если команда не распознана */
    boolean execute(List<String> words) throws Exception {
        String command = words.get(0);
        String argument = String.join(" ", words.subList(1, words.size())).trim();
        switch (command) {
            case "search" -> {
                if (argument.isEmpty()) {
                    out.println("Укажите название: search <название>");
                    return false;
                }
                search(argument);
            }
            case "recommend" -> recommend();
            case "help" -> help();
            default -> {
                out.println("Неизвестная команда: " + command);
                help();
                return false;
            }
        }
        return true;
    }

    void search(String query) throws Exception {
        List<Product> found = ProductStorage.load(storageFile).searchByName(query);
        send(ClientEvent.of(userId, ClientEvent.Type.SEARCH, query,
                found.stream().map(Product::productId).toList()));

        if (found.isEmpty()) {
            out.printf("По запросу «%s» ничего не найдено%n", query);
            return;
        }
        out.printf("Найдено по запросу «%s»: %d%n", query, found.size());
        for (Product p : found) {
            out.printf("  [%s] %s%n", p.productId(), p.name());
            out.printf("         %s | %s | %.2f %s | в наличии: %d | магазин %s%n",
                    p.category(), p.brand(),
                    p.price() == null ? 0 : p.price().amount(), p.price() == null ? "" : p.price().currency(),
                    p.stock() == null ? 0 : p.stock().available(), p.storeId());
            if (p.description() != null) {
                out.printf("         %s%n", p.description());
            }
        }
    }

    void recommend() throws Exception {
        Optional<Recommendation> rec = recommendations.forUser(userId);
        send(ClientEvent.of(userId, ClientEvent.Type.RECOMMEND, null,
                rec.map(r -> r.items().stream().map(Recommendation.Item::productId).toList()).orElse(List.of())));

        if (rec.isEmpty() || rec.get().items().isEmpty()) {
            out.printf("Для пользователя %s пока нет рекомендаций — они появятся после расчёта аналитики%n", userId);
            return;
        }
        out.printf("Рекомендации для %s (рассчитаны %s):%n", userId, rec.get().generatedAt());
        int i = 1;
        for (Recommendation.Item item : rec.get().items()) {
            out.printf("  %d. [%s] %s — %s (score %.2f)%n", i++, item.productId(), item.name(), item.category(), item.score());
        }
    }

    private void send(ClientEvent event) throws Exception {
        producer.send(new ProducerRecord<>(Topics.CLIENT_REQUESTS, event.userId(), event)).get();
    }

    private void interactive() throws Exception {
        out.printf("CLIENT API, пользователь %s. Команды: search <название>, recommend, help, exit%n", userId);
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        while (true) {
            out.print("> ");
            String line = in.readLine();
            if (line == null) {
                return;
            }
            line = line.trim();
            if (line.isEmpty()) {
                continue;
            }
            if (line.equals("exit") || line.equals("quit")) {
                return;
            }
            execute(Arrays.asList(line.split("\\s+")));
        }
    }

    private static void help() {
        out.println("""
                Команды:
                  search <название>   поиск товара по имени
                  recommend           персональные рекомендации
                  help                эта справка
                Параметр --user <id> задаёт пользователя (по умолчанию CLIENT_USER_ID или user_001)""");
    }

    @Override
    public void close() {
        producer.close();
    }
}
