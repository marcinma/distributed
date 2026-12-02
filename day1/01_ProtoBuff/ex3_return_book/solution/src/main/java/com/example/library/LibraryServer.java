package com.example.library;

import com.example.library.grpc.Book;
import com.example.library.grpc.BorrowRequest;
import com.example.library.grpc.LibraryServiceGrpc;
import com.example.library.grpc.ListBooksRequest;
import com.example.library.grpc.ListBooksResponse;
import com.example.library.grpc.ReturnRequest;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.TimeUnit;

/**
 * gRPC library server. Keeps 5 books in an in-memory map keyed by ISBN (see BookStore).
 * Serves two gRPC services on the same port:
 *   - library.LibraryService      protobuf messages (LibraryClient)
 *   - library.LibraryServiceAvro  Avro messages     (LibraryClientAvro)
 *
 * Usage: java -cp ... com.example.library.LibraryServer [port]   (default port 50051)
 */
public class LibraryServer {

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 50051;

        // One shared store: a book borrowed through one service is borrowed for both.
        BookStore store = new BookStore();

        Server server = NettyServerBuilder.forPort(port)
                .addService(new LibraryServiceImpl(store))   // library.LibraryService       (protobuf)
                .addService(new LibraryAvroService(store))   // library.LibraryServiceAvro   (Avro)
                .build()
                .start();
        System.out.println("Library server started on port " + port);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down library server");
            try {
                server.shutdown().awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                server.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }));

        server.awaitTermination();
    }

    /** Protobuf service (unchanged contract). Book data comes from the shared BookStore. */
    static class LibraryServiceImpl extends LibraryServiceGrpc.LibraryServiceImplBase {

        private final BookStore store;

        LibraryServiceImpl(BookStore store) {
            this.store = store;
        }

        @Override
        public void listBooks(ListBooksRequest request, StreamObserver<ListBooksResponse> responseObserver) {
            ListBooksResponse response = ListBooksResponse.newBuilder()
                    .addAllBooks(store.list().stream().map(LibraryServiceImpl::toProto).toList())
                    .build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        }

        @Override
        public void borrowBook(BorrowRequest request, StreamObserver<Book> responseObserver) {
            try {
                responseObserver.onNext(toProto(store.borrow(request.getIsbn())));
                responseObserver.onCompleted();
            } catch (StatusRuntimeException e) {
                responseObserver.onError(e);
            }
        }

        @Override
        public void returnBook(ReturnRequest request, StreamObserver<Book> responseObserver) {
            try {
                responseObserver.onNext(toProto(store.returnBook(request.getIsbn())));
                responseObserver.onCompleted();
            } catch (StatusRuntimeException e) {
                responseObserver.onError(e);
            }
        }

        private static Book toProto(BookStore.Entry e) {
            return Book.newBuilder()
                    .setIsbn(e.isbn())
                    .setTitle(e.title())
                    .setIsBorrowed(e.borrowed())
                    .build();
        }
    }
}
