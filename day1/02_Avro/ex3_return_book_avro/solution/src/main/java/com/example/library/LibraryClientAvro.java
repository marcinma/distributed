package com.example.library;

import com.example.library.avro.Book;
import com.example.library.avro.BorrowRequest;
import com.example.library.avro.ListBooksRequest;
import com.example.library.avro.ListBooksResponse;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCalls;

import java.util.concurrent.TimeUnit;

/**
 * gRPC library client that uses Avro messages (service library.LibraryServiceAvro).
 * Same behaviour as LibraryClient: lists all books and, if an ISBN is given, borrows that book.
 *
 * Usage: java -cp ... com.example.library.LibraryClientAvro <host> <port> [isbn]
 */
public class LibraryClientAvro {

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "localhost";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 50051;
        String isbn = args.length > 2 ? args[2] : null;

        ManagedChannel channel = NettyChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        int exitCode = 0;
        try {
            // No generated stub for Avro: call the method descriptors directly.
            CallOptions options = CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS);

            ListBooksResponse books = ClientCalls.blockingUnaryCall(
                    channel, LibraryAvroService.LIST_BOOKS, options, ListBooksRequest.newBuilder().build());
            printBooks(books);

            if (isbn != null) {
                System.out.println();
                System.out.println("Borrowing " + isbn + " (Avro) ...");
                try {
                    Book book = ClientCalls.blockingUnaryCall(
                            channel, LibraryAvroService.BORROW_BOOK, options,
                            BorrowRequest.newBuilder().setIsbn(isbn).build());
                    System.out.println("OK: borrowed \"" + book.getTitle() + "\"");
                } catch (StatusRuntimeException e) {
                    System.out.println("FAILED: " + e.getStatus().getCode()
                            + " - " + e.getStatus().getDescription());
                    exitCode = 1;
                }
            }
        } finally {
            channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
        System.exit(exitCode);
    }

    private static void printBooks(ListBooksResponse response) {
        System.out.println("Books in library (Avro):");
        for (Book b : response.getBooks()) {
            System.out.printf("  %-16s %-30s %s%n",
                    b.getIsbn(), b.getTitle(), b.getIsBorrowed() ? "BORROWED" : "available");
        }
    }
}
