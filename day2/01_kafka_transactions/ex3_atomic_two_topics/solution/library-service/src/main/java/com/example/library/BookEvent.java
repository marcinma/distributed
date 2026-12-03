package com.example.library;

/**
 * Message on topic "book-events" (exercise 01/ex3), JSON, Kafka key = isbn.
 * A fact for other services (statistics, notifications, search index): "this book was borrowed".
 *
 * @param eventId   unique id of the event. Derived from the request id, so a repeated
 *                  request produces the SAME event id – consumers can drop copies by this id.
 * @param requestId request that caused the event
 * @param isbn      the book
 * @param type      event type, here always BOOK_BORROWED
 * @param title     book title
 * @param at        time of the borrow (epoch milliseconds)
 */
public record BookEvent(String eventId, String requestId, String isbn, String type, String title, long at) {

    public static BookEvent borrowed(BorrowResult result) {
        return new BookEvent("borrowed-" + result.requestId(), result.requestId(), result.isbn(),
                "BOOK_BORROWED", result.book() == null ? null : result.book().title(), System.currentTimeMillis());
    }
}
