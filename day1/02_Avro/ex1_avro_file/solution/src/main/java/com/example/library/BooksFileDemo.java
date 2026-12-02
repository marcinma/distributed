package com.example.library;

import com.example.library.avro.Book;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;

import java.io.File;
import java.io.IOException;
import java.util.List;

/**
 * Writes the 5 library books to an Avro data file (schema is stored in the file),
 * then reads the file twice:
 *   - with the generated class Book (SpecificDatumReader)
 *   - without any generated class (GenericDatumReader, schema taken from the file)
 *
 * Usage: java -cp ... com.example.library.BooksFileDemo [file]   (default: books.avro)
 */
public class BooksFileDemo {

    public static void main(String[] args) throws IOException {
        File file = new File(args.length > 0 ? args[0] : "books.avro");

        write(file, List.of(
                book("978-0132350884", "Clean Code", "Robert C. Martin"),
                book("978-0201633610", "Design Patterns", null),
                book("978-0134685991", "Effective Java", "Joshua Bloch"),
                book("978-1617294945", "Spring in Action", "Craig Walls"),
                book("978-0596007126", "Head First Design Patterns", null)));

        readSpecific(file);
        readGeneric(file);
    }

    static Book book(String isbn, String title, String author) {
        return Book.newBuilder()
                .setIsbn(isbn)
                .setTitle(title)
                .setIsBorrowed(false)
                .setAuthor(author)          // null is allowed: the type is ["null","string"]
                .build();
    }

    /** Data file = header (schema + codec) + blocks of records. */
    static void write(File file, List<Book> books) throws IOException {
        try (DataFileWriter<Book> writer = new DataFileWriter<>(new SpecificDatumWriter<>(Book.class))) {
            writer.setCodec(CodecFactory.deflateCodec(6));      // compress the blocks
            writer.create(Book.getClassSchema(), file);         // writes the header with the schema
            for (Book b : books) {
                writer.append(b);
            }
        }
        System.out.println("Written " + books.size() + " books to " + file + " (" + file.length() + " bytes)");
        System.out.println();
    }

    /** Reader with the generated class: typed getters. */
    static void readSpecific(File file) throws IOException {
        System.out.println("== Specific reader (generated class Book)");
        try (DataFileReader<Book> reader = new DataFileReader<>(file, new SpecificDatumReader<>(Book.class))) {
            for (Book b : reader) {
                System.out.printf("  %-16s %-30s %s%n", b.getIsbn(), b.getTitle(),
                        b.getAuthor() == null ? "(no author)" : b.getAuthor());
            }
        }
        System.out.println();
    }

    /** Reader without a generated class: the schema comes from the file header. */
    static void readGeneric(File file) throws IOException {
        System.out.println("== Generic reader (no generated class)");
        try (DataFileReader<GenericRecord> reader = new DataFileReader<>(file, new GenericDatumReader<>())) {
            System.out.println("Schema in the file:");
            System.out.println(reader.getSchema().toString(true));
            System.out.println("Codec: " + reader.getMetaString("avro.codec"));
            for (GenericRecord r : reader) {
                // Generic strings are org.apache.avro.util.Utf8 -> use toString()
                System.out.println("  " + r.get("isbn") + "  " + r.get("title"));
            }
        }
    }
}
