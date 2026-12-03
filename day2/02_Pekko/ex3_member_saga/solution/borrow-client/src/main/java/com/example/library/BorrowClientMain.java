package com.example.library;

import io.quarkus.runtime.QuarkusApplication;
import io.quarkus.runtime.annotations.QuarkusMain;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.time.Duration;
import java.util.concurrent.TimeoutException;

/**
 * Command line: borrow one book over Kafka, print the result, exit.
 *
 *   java -jar borrow-client/target/quarkus-app/quarkus-run.jar [isbn] [memberId]
 *
 * Exit code: 0 = BORROWED, 1 = NOT_FOUND or ALREADY_BORROWED, 2 = no answer (timeout).
 * (Same idea as the REST curl client: 0 only when the borrow worked.)
 */
@QuarkusMain
public class BorrowClientMain implements QuarkusApplication {

    static final String DEFAULT_ISBN = "978-0134685991";

    @Inject
    BorrowClient client;

    @ConfigProperty(name = "borrow.timeout", defaultValue = "15s")
    Duration timeout;

    @Override
    public int run(String... args) throws Exception {
        String isbn = args.length > 0 && !args[0].isBlank() ? args[0] : DEFAULT_ISBN;
        // Exercise 02/ex3: optional second argument = member id (null = no member check)
        String memberId = args.length > 1 && !args[1].isBlank() ? args[1] : null;

        System.out.println("== borrow " + isbn + (memberId == null ? "" : " for member " + memberId));
        try {
            BorrowResult result = client.borrow(isbn, memberId, timeout);
            System.out.println(result.status() + ": " + result.message());
            if (result.book() != null) {
                System.out.println(result.book());
            }
            return result.status() == BorrowResult.Status.BORROWED ? 0 : 1;
        } catch (TimeoutException e) {
            System.out.println("TIMEOUT: no answer within " + timeout.toSeconds() + " s. Is library-service running?");
            return 2;
        }
    }
}
