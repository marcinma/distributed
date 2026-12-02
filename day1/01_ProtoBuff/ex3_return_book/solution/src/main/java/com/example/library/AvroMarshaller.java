package com.example.library;

import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;

/**
 * gRPC marshaller that encodes messages with Avro binary encoding instead of protobuf.
 * gRPC only moves bytes, so any format works as long as client and server use the same one.
 */
public class AvroMarshaller<T extends SpecificRecord> implements MethodDescriptor.Marshaller<T> {

    private final SpecificDatumWriter<T> writer;
    private final SpecificDatumReader<T> reader;

    public AvroMarshaller(Class<T> type) {
        this.writer = new SpecificDatumWriter<>(type);
        this.reader = new SpecificDatumReader<>(type);
    }

    @Override
    public InputStream stream(T value) {
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            writer.write(value, encoder);
            encoder.flush();
            return new ByteArrayInputStream(out.toByteArray());
        } catch (IOException e) {
            throw Status.INTERNAL.withDescription("Avro encoding failed").withCause(e).asRuntimeException();
        }
    }

    @Override
    public T parse(InputStream stream) {
        try {
            BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(stream, null);
            return reader.read(null, decoder);
        } catch (IOException e) {
            throw Status.INTERNAL.withDescription("Avro decoding failed").withCause(e).asRuntimeException();
        }
    }
}
