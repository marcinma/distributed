package com.example.library;

import com.example.library.avro.Book;
import com.example.library.avro.ReturnRequest;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCalls;

import java.util.concurrent.TimeUnit;

/**
 * gRPC client that returns a borrowed book with Avro messages (service library.LibraryServiceAvro).
 * Same behaviour as ReturnClient (protobuf).
 *
 * Usage: java -cp ... com.example.library.ReturnClientAvro <host> <port> <isbn>
 * Exit code: 0 = returned, 1 = NOT_FOUND / FAILED_PRECONDITION / other error.
 */
public class ReturnClientAvro {

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "localhost";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 50051;
        String isbn = args.length > 2 ? args[2] : "978-0201633610";

        ManagedChannel channel = NettyChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        int exitCode = 0;
        try {
            // No generated stub for Avro: call the method descriptor directly.
            CallOptions options = CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS);

            System.out.println("Returning " + isbn + " (Avro) ...");
            try {
                Book book = ClientCalls.blockingUnaryCall(
                        channel, LibraryAvroService.RETURN_BOOK, options,
                        ReturnRequest.newBuilder().setIsbn(isbn).build());
                System.out.println("OK: returned \"" + book.getTitle() + "\" (borrowed=" + book.getIsBorrowed() + ")");
            } catch (StatusRuntimeException e) {
                System.out.println("FAILED: " + e.getStatus().getCode()
                        + " - " + e.getStatus().getDescription());
                exitCode = 1;
            }
        } finally {
            channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
        System.exit(exitCode);
    }
}
