package com.example.library;

import com.example.library.grpc.Book;
import com.example.library.grpc.BorrowRequest;
import com.example.library.grpc.LibraryServiceGrpc;
import com.example.library.grpc.ListBooksRequest;
import com.example.library.grpc.ListBooksResponse;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;

import java.util.concurrent.TimeUnit;

/**
 * gRPC library client. Lists all books and, if an ISBN is given, borrows that book.
 *
 * Usage: java -cp ... com.example.library.LibraryClient <host> <port> [isbn]
 */
public class LibraryClient {

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "localhost";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 50051;
        String isbn = args.length > 2 ? args[2] : null;

        ManagedChannel channel = NettyChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        int exitCode = 0;
        try {
            LibraryServiceGrpc.LibraryServiceBlockingStub stub =
                    LibraryServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS);

            printBooks(stub.listBooks(ListBooksRequest.getDefaultInstance()));

            if (isbn != null) {
                System.out.println();
                System.out.println("Borrowing " + isbn + " ...");
                try {
                    Book book = stub.borrowBook(BorrowRequest.newBuilder().setIsbn(isbn).build());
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
        System.out.println("Books in library:");
        for (Book b : response.getBooksList()) {
            System.out.printf("  %-16s %-30s %s%n",
                    b.getIsbn(), b.getTitle(), b.getIsBorrowed() ? "BORROWED" : "available");
        }
    }
}
