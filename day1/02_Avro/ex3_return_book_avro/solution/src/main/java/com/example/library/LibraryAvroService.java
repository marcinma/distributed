package com.example.library;

import com.example.library.avro.Book;
import com.example.library.avro.BorrowRequest;
import com.example.library.avro.ListBooksRequest;
import com.example.library.avro.ListBooksResponse;
import com.example.library.avro.ReturnRequest;
import io.grpc.BindableService;
import io.grpc.MethodDescriptor;
import io.grpc.ServerServiceDefinition;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;

/**
 * gRPC service "library.LibraryServiceAvro" with Avro-encoded messages.
 *
 * protoc-gen-grpc-java generates this kind of code for protobuf. For Avro there is no
 * generator, so the service name, method descriptors and binding are written by hand.
 * The method descriptors are also used by LibraryClientAvro.
 */
public class LibraryAvroService implements BindableService {

    public static final String SERVICE_NAME = "library.LibraryServiceAvro";

    public static final MethodDescriptor<ListBooksRequest, ListBooksResponse> LIST_BOOKS =
            MethodDescriptor.<ListBooksRequest, ListBooksResponse>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE_NAME, "ListBooks"))
                    .setRequestMarshaller(new AvroMarshaller<>(ListBooksRequest.class))
                    .setResponseMarshaller(new AvroMarshaller<>(ListBooksResponse.class))
                    .build();

    public static final MethodDescriptor<BorrowRequest, Book> BORROW_BOOK =
            MethodDescriptor.<BorrowRequest, Book>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE_NAME, "BorrowBook"))
                    .setRequestMarshaller(new AvroMarshaller<>(BorrowRequest.class))
                    .setResponseMarshaller(new AvroMarshaller<>(Book.class))
                    .build();

    /** New call (exercise 02/ex3): same name and meaning as ReturnBook in library.proto. */
    public static final MethodDescriptor<ReturnRequest, Book> RETURN_BOOK =
            MethodDescriptor.<ReturnRequest, Book>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE_NAME, "ReturnBook"))
                    .setRequestMarshaller(new AvroMarshaller<>(ReturnRequest.class))
                    .setResponseMarshaller(new AvroMarshaller<>(Book.class))
                    .build();

    private final BookStore store;

    public LibraryAvroService(BookStore store) {
        this.store = store;
    }

    @Override
    public ServerServiceDefinition bindService() {
        return ServerServiceDefinition.builder(SERVICE_NAME)
                .addMethod(LIST_BOOKS, ServerCalls.asyncUnaryCall(this::listBooks))
                .addMethod(BORROW_BOOK, ServerCalls.asyncUnaryCall(this::borrowBook))
                .addMethod(RETURN_BOOK, ServerCalls.asyncUnaryCall(this::returnBook))
                .build();
    }

    private void listBooks(ListBooksRequest request, StreamObserver<ListBooksResponse> responseObserver) {
        ListBooksResponse response = ListBooksResponse.newBuilder()
                .setBooks(store.list().stream().map(LibraryAvroService::toAvro).toList())
                .build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    private void borrowBook(BorrowRequest request, StreamObserver<Book> responseObserver) {
        try {
            responseObserver.onNext(toAvro(store.borrow(request.getIsbn())));
            responseObserver.onCompleted();
        } catch (StatusRuntimeException e) {
            responseObserver.onError(e);
        }
    }

    private void returnBook(ReturnRequest request, StreamObserver<Book> responseObserver) {
        try {
            // Same BookStore as the protobuf service -> same rules and the same shared state
            responseObserver.onNext(toAvro(store.returnBook(request.getIsbn())));
            responseObserver.onCompleted();
        } catch (StatusRuntimeException e) {
            responseObserver.onError(e);
        }
    }

    private static Book toAvro(BookStore.Entry e) {
        return Book.newBuilder()
                .setIsbn(e.isbn())
                .setTitle(e.title())
                .setIsBorrowed(e.borrowed())
                .build();
    }
}
