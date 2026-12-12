package com.example;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.example.Distributed.Book;
import com.example.Distributed.BookEventListener;
import com.example.Distributed.BookEventPublisher;
import com.example.Distributed.BookLookupService;
import com.example.Distributed.FormatStrategy;
import com.example.Distributed.Notifier;
import com.example.Distributed.PlainFormat;
import com.example.Distributed.RefactoredCatalogFacade;
import com.example.Distributed.UrgentBookDecorator;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class DistributedTest 
{

    // Simple in-memory test double for BookEventPublisher
    static class InMemoryBookPublisher implements BookEventPublisher {
        String lastTopic;
        String lastKey;
        String lastPayload;
        int publishCount = 0;

        @Override
        public void publish(String topic, String key, String payload) {
            this.lastTopic = topic;
            this.lastKey = key;
            this.lastPayload = payload;
            this.publishCount++;
        }
    }

    private InMemoryBookPublisher fakePublisher;
    private FormatStrategy formatStrategy;
    private final String testTopic = "test-book-topic";

    @BeforeEach
    void setUp() {
        fakePublisher = new InMemoryBookPublisher();
        formatStrategy = new PlainFormat();
    }

    @Test
    @DisplayName("Builder should construct Book with expected values and defaults")
    void testBookBuilder() {
        Book customBook = new Book.Builder()
                .title("Dune")
                .author("Frank Herbert")
                .publishYear(1965)
                .priority(true)
                .build();

        assertEquals("Dune", customBook.getTitle());
        assertEquals("Frank Herbert", customBook.getAuthor());
        assertEquals(1965, customBook.getPublishYear());
        assertTrue(customBook.isPriority());

        Book defaultBook = new Book.Builder().build();
        assertEquals("Unknown Title", defaultBook.getTitle());
        assertEquals("Unknown Author", defaultBook.getAuthor());
        assertEquals(0, defaultBook.getPublishYear());
        assertFalse(defaultBook.isPriority());
    }

    @Test
    @DisplayName("PlainFormat strategy should format book metadata cleanly")
    void testPlainFormatStrategy() {
        Book book = new Book.Builder()
                .title("Clean Code")
                .author("Robert C. Martin")
                .publishYear(2008)
                .build();

        String formatted = formatStrategy.format(book);
        assertEquals("Clean Code by Robert C. Martin (2008)", formatted);
    }

    @Test
    @DisplayName("RefactoredCatalogFacade should format and publish PRIORITY event")
    void testFacadePublishesPriorityBook() throws Exception {
        // Stub lookup service so no real HTTP call is made
        BookLookupService stubLookup = (query, priority) -> new Book.Builder()
                .title("The Pragmatic Programmer")
                .author("Andy Hunt")
                .publishYear(1999)
                .priority(priority)
                .build();

        RefactoredCatalogFacade facade =
                new RefactoredCatalogFacade(stubLookup, formatStrategy, fakePublisher, testTopic);

        String result = facade.addBookToReadingList("Pragmatic", true);

        assertEquals("The Pragmatic Programmer by Andy Hunt (1999)", result);
        assertEquals(1, fakePublisher.publishCount);
        assertEquals(testTopic, fakePublisher.lastTopic);
        assertEquals("The Pragmatic Programmer", fakePublisher.lastKey);
        assertEquals("PRIORITY|The Pragmatic Programmer by Andy Hunt (1999)", fakePublisher.lastPayload);
    }

    @Test
    @DisplayName("RefactoredCatalogFacade should publish STANDARD event when priority is false")
    void testFacadePublishesStandardBook() throws Exception {
        BookLookupService stubLookup = (query, priority) -> new Book.Builder()
                .title("Refactoring")
                .author("Martin Fowler")
                .publishYear(1999)
                .priority(priority)
                .build();

        RefactoredCatalogFacade facade =
                new RefactoredCatalogFacade(stubLookup, formatStrategy, fakePublisher, testTopic);

        facade.addBookToReadingList("Refactoring", false);

        assertEquals("STANDARD|Refactoring by Martin Fowler (1999)", fakePublisher.lastPayload);
    }

    @Test
    @DisplayName("RefactoredCatalogFacade should propagate exceptions from lookup service")
    void testFacadePropagatesLookupFailure() {
        BookLookupService failingLookup = (query, priority) -> {
            throw new RuntimeException("Open Library API unreachable");
        };

        RefactoredCatalogFacade facade =
                new RefactoredCatalogFacade(failingLookup, formatStrategy, fakePublisher, testTopic);

        assertThrows(RuntimeException.class, () -> facade.addBookToReadingList("Any Book", true));
        assertEquals(0, fakePublisher.publishCount);
    }

    @Test
    @DisplayName("UrgentBookDecorator should prepend MUST READ banner to wrapped notifier")
    void testUrgentBookDecorator() {
        List<String> sentMessages = new ArrayList<>();
        Notifier baseNotifier = sentMessages::add;
        Notifier urgentNotifier = new UrgentBookDecorator(baseNotifier);

        urgentNotifier.send("Design Patterns by GoF (1994)");

        assertEquals(1, sentMessages.size());
        assertEquals("*** MUST READ *** Design Patterns by GoF (1994)", sentMessages.get(0));
    }

    @Test
    @DisplayName("BookEventListener observer should route PRIORITY vs STANDARD payloads properly")
    void testObserverRoutingWithDecorator() {
        List<String> deliveredAlerts = new ArrayList<>();

        BookEventListener listener = payload -> {
            Notifier notifier = deliveredAlerts::add;
            if (payload.startsWith("PRIORITY|")) {
                notifier = new UrgentBookDecorator(notifier);
            }
            notifier.send(payload.substring(payload.indexOf('|') + 1));
        };

        listener.onBookReceived("STANDARD|Hobbit by J.R.R. Tolkien (1937)");
        listener.onBookReceived("PRIORITY|1984 by George Orwell (1949)");

        assertEquals(2, deliveredAlerts.size());
        assertEquals("Hobbit by J.R.R. Tolkien (1937)", deliveredAlerts.get(0));
        assertEquals("*** MUST READ *** 1984 by George Orwell (1949)", deliveredAlerts.get(1));
    }
}
