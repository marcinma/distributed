package com.example.library;

import com.example.library.v2.BookState;
import com.google.protobuf.InvalidProtocolBufferException;

/**
 * Shows what happens when an old and a new version of the Book message talk to each other.
 *
 *   1. new writer (v2) -> old reader (v1)   forward compatibility
 *   2. old writer (v1) -> new reader (v2)   backward compatibility
 *   3. v2 -> v1 -> change -> v1 bytes -> v2  unknown fields survive a round trip
 *
 * Usage: java -cp ... com.example.library.EvolutionDemo
 */
public class EvolutionDemo {

    public static void main(String[] args) throws InvalidProtocolBufferException {
        newWriterOldReader();
        oldWriterNewReader();
        roundTripThroughOldService();
    }

    /** 1. The new service sends v2 bytes, an old client reads them as v1. */
    static void newWriterOldReader() throws InvalidProtocolBufferException {
        System.out.println("== 1. new writer (v2) -> old reader (v1)");
        com.example.library.v2.Book v2 = newBook();
        byte[] bytes = v2.toByteArray();

        com.example.library.v1.Book v1 = com.example.library.v1.Book.parseFrom(bytes);
        System.out.println("v1 sees isbn       : " + v1.getIsbn());
        System.out.println("v1 sees title      : " + v1.getTitle());
        System.out.println("v1 sees is_borrowed: " + v1.getIsBorrowed() + "   (not sent by v2 -> default false)");
        // Fields 4, 5, 6 are unknown to v1. They are not lost, they are kept as "unknown fields".
        System.out.println("v1 unknown fields  : " + v1.getUnknownFields().asMap().keySet());
        System.out.println();
    }

    /** 2. An old client sends v1 bytes, the new service reads them as v2. */
    static void oldWriterNewReader() throws InvalidProtocolBufferException {
        System.out.println("== 2. old writer (v1) -> new reader (v2)");
        com.example.library.v1.Book v1 = com.example.library.v1.Book.newBuilder()
                .setIsbn("978-0134685991")
                .setTitle("Effective Java")
                .setIsBorrowed(true)
                .build();

        com.example.library.v2.Book v2 = com.example.library.v2.Book.parseFrom(v1.toByteArray());
        System.out.println("v2 sees isbn   : " + v2.getIsbn());
        System.out.println("v2 sees title  : " + v2.getTitle());
        System.out.println("v2 sees author : '" + v2.getAuthor() + "'   (not sent -> empty string)");
        System.out.println("v2 sees tags   : " + v2.getTagsList() + "   (not sent -> empty list)");
        System.out.println("v2 sees state  : " + v2.getState() + "   (not sent -> 0 = UNSPECIFIED)");
        // Field 3 is reserved in v2, so v2 has no getter for it. The value is an unknown field.
        System.out.println("v2 unknown fields: " + v2.getUnknownFields().asMap().keySet()
                + "   (old is_borrowed=true is still in the bytes)");
        if (v2.getState() == BookState.BOOK_STATE_UNSPECIFIED) {
            System.out.println("-> the new service must handle UNSPECIFIED (data from an old client)");
        }
        System.out.println();
    }

    /** 3. New data goes through an old service that changes one field and sends it on. */
    static void roundTripThroughOldService() throws InvalidProtocolBufferException {
        System.out.println("== 3. v2 -> old service (v1) changes the title -> v2");
        byte[] fromNewService = newBook().toByteArray();

        com.example.library.v1.Book inOldService = com.example.library.v1.Book.parseFrom(fromNewService);
        com.example.library.v1.Book changed = inOldService.toBuilder()
                .setTitle("Effective Java, 3rd Edition")
                .build();

        com.example.library.v2.Book back = com.example.library.v2.Book.parseFrom(changed.toByteArray());
        System.out.println("title  : " + back.getTitle() + "   (changed by the old service)");
        System.out.println("author : " + back.getAuthor() + "   (unknown to the old service, but kept)");
        System.out.println("tags   : " + back.getTagsList());
        System.out.println("state  : " + back.getState());
    }

    private static com.example.library.v2.Book newBook() {
        return com.example.library.v2.Book.newBuilder()
                .setIsbn("978-0134685991")
                .setTitle("Effective Java")
                .setAuthor("Joshua Bloch")
                .addTags("java")
                .addTags("best-practices")
                .setState(BookState.BORROWED)
                .build();
    }
}
