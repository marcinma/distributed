package com.example.library;

import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.SchemaCompatibility.Incompatibility;
import org.apache.avro.SchemaCompatibility.SchemaPairCompatibility;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;

/**
 * Avro schema evolution: data written with one schema (writer schema) is read with another
 * schema (reader schema). Avro matches the fields BY NAME (or alias) and fills missing fields
 * with the reader's default value.
 *
 *   1. v1 data -> v2 reader      (backward compatible: new reader, old data)
 *   2. v2 data -> v1 reader      (forward compatible?  old reader, new data)
 *   3. v1 data -> v2-bad reader  (new field without default)
 *
 * Usage: java -cp ... com.example.library.AvroEvolutionDemo
 */
public class AvroEvolutionDemo {

    public static void main(String[] args) throws IOException {
        Schema v1 = load("/book-v1.avsc");
        Schema v2 = load("/book-v2.avsc");
        Schema v2bad = load("/book-v2-bad.avsc");

        // Data written by an old service (v1)
        GenericRecord oldBook = new GenericData.Record(v1);
        oldBook.put("isbn", "978-0134685991");
        oldBook.put("title", "Effective Java");
        oldBook.put("isBorrowed", true);
        byte[] v1Bytes = encode(oldBook, v1);

        // Data written by a new service (v2)
        GenericRecord newBook = new GenericData.Record(v2);
        newBook.put("isbn", "978-0132350884");
        newBook.put("name", "Clean Code");
        newBook.put("author", "Robert C. Martin");
        newBook.put("isBorrowed", false);
        newBook.put("tags", List.of("java", "clean-code"));
        byte[] v2Bytes = encode(newBook, v2);

        System.out.println("v1 record: " + v1Bytes.length + " bytes (no field names, no schema inside)");
        System.out.println("v2 record: " + v2Bytes.length + " bytes");
        System.out.println();

        readWith("1. v1 data -> v2 reader", v1Bytes, v1, v2);
        readWith("2. v2 data -> v1 reader", v2Bytes, v2, v1);
        readWith("3. v1 data -> v2-bad reader", v1Bytes, v1, v2bad);
    }

    /** Checks compatibility first, then tries to decode. */
    static void readWith(String title, byte[] bytes, Schema writer, Schema reader) {
        System.out.println("== " + title);

        SchemaPairCompatibility check = SchemaCompatibility.checkReaderWriterCompatibility(reader, writer);
        System.out.println("compatibility: " + check.getType());
        for (Incompatibility i : check.getResult().getIncompatibilities()) {
            System.out.println("  - " + i.getType() + " at " + i.getLocation() + ": " + i.getMessage());
        }

        try {
            GenericDatumReader<GenericRecord> datumReader = new GenericDatumReader<>(writer, reader);
            GenericRecord result = datumReader.read(null, DecoderFactory.get().binaryDecoder(bytes, null));
            System.out.println("read OK: " + result);
        } catch (IOException | AvroRuntimeException e) {
            System.out.println("read FAILED: " + e.getClass().getSimpleName() + ": " + e.getMessage());
        }
        System.out.println();
    }

    /** Avro binary encoding of one record: only the values, in schema order. */
    static byte[] encode(GenericRecord record, Schema schema) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        encoder.flush();
        return out.toByteArray();
    }

    /** New Parser for each file: all three schemas use the same name com.example.library.avro.Book. */
    static Schema load(String resource) throws IOException {
        try (InputStream in = AvroEvolutionDemo.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IOException("Schema not found on classpath: " + resource);
            }
            return new Schema.Parser().parse(in);
        }
    }
}
