package com.example.library.client;

/** Copy of the server's book JSON (the client shares no Java code with the server, only the JSON format). */
public record Book(String isbn, String title, boolean borrowed) {
}
