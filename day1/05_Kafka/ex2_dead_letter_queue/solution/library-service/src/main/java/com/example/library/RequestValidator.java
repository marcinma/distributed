package com.example.library;

/**
 * Checks incoming Kafka requests (exercise 05/ex2).
 *
 * "Not found" or "already borrowed" are normal business answers (an unknown ISBN like "123" still gets
 * NOT_FOUND). A request WITHOUT requestId or WITHOUT isbn is a broken ("poison") message: the client
 * cannot match an answer to it, and there is nothing to look up.
 * Such messages throw InvalidRequestException and go to the dead letter topic.
 */
public final class RequestValidator {

    /** Broken request -> the message goes to the dead letter queue. */
    public static class InvalidRequestException extends RuntimeException {
        public InvalidRequestException(String message) {
            super(message);
        }
    }

    private RequestValidator() {
    }

    public static void check(String requestId, String isbn) {
        if (requestId == null || requestId.isBlank()) {
            throw new InvalidRequestException("requestId is missing");
        }
        if (isbn == null || isbn.isBlank()) {
            throw new InvalidRequestException("isbn is missing (request " + requestId + ")");
        }
    }
}
