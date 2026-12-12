package com.example;

import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
public class Distributed 
{

    public static void main(String[] args) throws Exception 
    {
        String brokers = "localhost:9092";
        CatalogFacade facade = new CatalogFacade(brokers);

        // Inline Kafka consumer loop mixed into main()
        List<BookEventListener> listeners = new ArrayList<>();
        listeners.add(payload -> 
        {
            Notifier notifier = new ConsoleNotifier();
            if (payload.startsWith("PRIORITY|")) 
            {
                notifier = new UrgentBookDecorator(notifier);
            }
            notifier.send(payload.substring(payload.indexOf('|') + 1));
        });

        Thread consumerThread = new Thread(() -> 
        {
            try (KafkaConsumer<String, String> consumer = MessageBusFactory.createConsumer(brokers, "bookpulse-group")) {
                consumer.subscribe(Collections.singletonList("book-reading-list"));
                while (!Thread.currentThread().isInterrupted()) 
                {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                    for (ConsumerRecord<String, String> record : records) 
                    {
                        for (BookEventListener listener : listeners) 
                        {
                            listener.onBookReceived(record.value());
                        }
                    }
                }
            }
        });
        consumerThread.setDaemon(true);
        consumerThread.start();

        HttpServer server = HttpServer.create(new InetSocketAddress(8080), 0);
        server.createContext("/books", exchange -> 
        {
            if ("POST".equalsIgnoreCase(exchange.getRequestMethod())) 
            {
                String query = exchange.getRequestURI().getQuery();
                String title = (query != null && query.contains("title="))
                        ? URLDecoder.decode(query.split("title=")[1].split("&")[0], StandardCharsets.UTF_8)
                        : "Clean Code";
                boolean priority = query != null && query.contains("priority=true");

                try 
                {
                    String result = facade.addBookToReadingList(title, priority);
                    byte[] resp = ("Queued: " + result + "\n").getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(202, resp.length);
                    try (OutputStream os = exchange.getResponseBody()) 
                    {
                        os.write(resp);
                    }
                } 
                catch (Exception e) 
                {
                    exchange.sendResponseHeaders(500, -1);
                }
            } 
            else 
            {
                exchange.sendResponseHeaders(405, -1);
            }
        });
        server.start();
        System.out.println("InitialBookPulse running on port 8080...");
    }
    // 1. BUILDER PATTERN
    static class Book 
    {
        private final String title;
        private final String author;
        private final int publishYear;
        private final boolean priority;

        private Book(Builder builder) 
        {
            this.title = builder.title;
            this.author = builder.author;
            this.publishYear = builder.publishYear;
            this.priority = builder.priority;
        }

        public String getTitle() { return title; }
        public String getAuthor() { return author; }
        public int getPublishYear() { return publishYear; }
        public boolean isPriority() { return priority; }

        public static class Builder 
        {
            private String title = "Unknown Title";
            private String author = "Unknown Author";
            private int publishYear = 0;
            private boolean priority = false;

            public Builder title(String title) { this.title = title; return this; }
            public Builder author(String author) { this.author = author; return this; }
            public Builder publishYear(int publishYear) { this.publishYear = publishYear; return this; }
            public Builder priority(boolean priority) { this.priority = priority; return this; }
            public Book build() { return new Book(this); }
        }
    }

    // 2. ADAPTER PATTERN
    static interface BookLookupService 
    {
        Book fetchByTitle(String query, boolean priority) throws Exception;
    }

    static class OpenLibraryAdapter implements BookLookupService 
    {
        private final HttpClient httpClient = HttpClient.newHttpClient();

        @Override
        public Book fetchByTitle(String query, boolean priority) throws Exception 
        {
            String encoded = URLEncoder.encode(query, StandardCharsets.UTF_8);
            String url = "https://openlibrary.org/search.json?q=" + encoded + "&limit=1";

            HttpRequest request = HttpRequest.newBuilder().uri(URI.create(url)).GET().build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            String json = response.body();

            String title = extractFirstMatch(json, "\"title\"\\s*:\\s*\"([^\"]+)\"", query);
            String author = extractFirstMatch(json, "\"author_name\"\\s*:\\s*\\[\"([^\"]+)\"", "Unknown Author");
            String yearStr = extractFirstMatch(json, "\"first_publish_year\"\\s*:\\s*(\\d{4})", "0");

            return new Book.Builder()
                    .title(title)
                    .author(author)
                    .publishYear(Integer.parseInt(yearStr))
                    .priority(priority)
                    .build();
        }

        private String extractFirstMatch(String text, String regex, String fallback) 
        {
            Matcher matcher = Pattern.compile(regex).matcher(text);
            return matcher.find() ? matcher.group(1) : fallback;
        }
    }

    // 3. FACTORY PATTERN
    static class MessageBusFactory 
    {
        public static KafkaProducer<String, String> createProducer(String bootstrapServers) 
        {
            Properties props = new Properties();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            return new KafkaProducer<>(props);
        }

        public static KafkaConsumer<String, String> createConsumer(String bootstrapServers, String groupId) 
        {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            return new KafkaConsumer<>(props);
        }
    }

    // 4. STRATEGY PATTERN
    static interface FormatStrategy 
    {
        String format(Book book);
    }

    static class PlainFormat implements FormatStrategy 
    {
        @Override
        public String format(Book book) 
        {
            return book.getTitle() + " by " + book.getAuthor() + " (" + book.getPublishYear() + ")";
        }
    }

    // 5. DECORATOR PATTERN
    static interface Notifier 
    {
        void send(String message);
    }

    static class ConsoleNotifier implements Notifier 
    {
        @Override
        public void send(String message) 
        {
            System.out.println("[READING LIST] " + message);
        }
    }

    static class UrgentBookDecorator implements Notifier 
    {
        private final Notifier wrapped;

        public UrgentBookDecorator(Notifier wrapped) 
        {
            this.wrapped = wrapped;
        }

        @Override
        public void send(String message) 
        {
            wrapped.send("*** MUST READ *** " + message);
        }
    }

    // 6. OBSERVER PATTERN
    static interface BookEventListener 
    {
        void onBookReceived(String payload);
    }

    // 7. FACADE PATTERN
    static class CatalogFacade 
    {
        private final BookLookupService lookupService = new OpenLibraryAdapter();
        private final FormatStrategy formatStrategy = new PlainFormat();
        private final KafkaProducer<String, String> producer;
        private final String topic = "book-reading-list";

        public CatalogFacade(String brokers) 
        {
            this.producer = MessageBusFactory.createProducer(brokers);
        }

        public String addBookToReadingList(String query, boolean priority) throws Exception 
        {
            Book book = lookupService.fetchByTitle(query, priority);
            String formatted = formatStrategy.format(book);
            String payload = (book.isPriority() ? "PRIORITY|" : "STANDARD|") + formatted;
            producer.send(new ProducerRecord<>(topic, book.getTitle(), payload));
            return formatted;
        }
    }

}
