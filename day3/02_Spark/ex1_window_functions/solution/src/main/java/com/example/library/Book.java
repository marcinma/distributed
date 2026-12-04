package com.example.library;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * A book in the library (same fields as in the REST, gRPC and Kafka examples).
 * <p>
 * A Java bean, not a record: {@code Encoders.bean(Book.class)} needs a no-args constructor,
 * getters and setters. Lombok generates them. Property names = column names of table {@code books}.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Book implements Serializable {
    private String isbn;
    private String title;
    private boolean borrowed;
}
