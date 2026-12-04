package com.example.library;

/**
 * Marker interface. Every message sent between cluster nodes and every stored event implements it.
 * application.conf binds it to Pekko's Jackson CBOR serializer (binary JSON).
 */
public interface CborSerializable {
}
