package com.example.library;

/**
 * One business event derived from a change of table borrowings (exercise 06):
 * BORROWED (a new row) or RETURNED (returned_at set).
 * <p>
 * A Flink POJO (public no-args constructor, public fields), so Flink serializes it efficiently.
 * Same idea as "OrderChange" in the workshop example.
 */
public class BorrowingChange {

    public static final String BORROWED = "BORROWED";
    public static final String RETURNED = "RETURNED";

    /** borrowings.id = the loan */
    public long id;
    public String isbn;
    public String borrower;
    /** BORROWED or RETURNED */
    public String type;
    /** Event time in epoch milliseconds: borrowed_at or returned_at (UTC) */
    public long eventTime;

    public BorrowingChange() {
    }

    public BorrowingChange(long id, String isbn, String borrower, String type, long eventTime) {
        this.id = id;
        this.isbn = isbn;
        this.borrower = borrower;
        this.type = type;
        this.eventTime = eventTime;
    }

    public boolean isBorrow() {
        return BORROWED.equals(type);
    }

    public boolean isReturn() {
        return RETURNED.equals(type);
    }

    @Override
    public String toString() {
        return type + "(loan " + id + ", " + isbn + ", " + borrower + ", " + java.time.Instant.ofEpochMilli(eventTime) + ")";
    }
}
