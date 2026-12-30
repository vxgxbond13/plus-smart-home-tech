package ru.yandex.practicum.kafka.serializer;

import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/**
 * Serializes Avro {@link SpecificRecord} messages into raw Avro binary format
 * without any Schema Registry framing (magic byte or schema id prefix).
 */
public class GeneralAvroSerializer implements Serializer<SpecificRecord> {

    private final EncoderFactory encoderFactory = EncoderFactory.get();

    @Override
    public byte[] serialize(String topic, SpecificRecord data) {
        if (data == null) {
            return null;
        }

        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            DatumWriter<SpecificRecord> writer = new SpecificDatumWriter<>(data.getSchema());
            Encoder encoder = encoderFactory.binaryEncoder(out, null);
            writer.write(data, encoder);
            encoder.flush();
            return out.toByteArray();
        } catch (IOException e) {
            throw new SerializationException("Failed to serialize Avro record for topic " + topic, e);
        }
    }
}
