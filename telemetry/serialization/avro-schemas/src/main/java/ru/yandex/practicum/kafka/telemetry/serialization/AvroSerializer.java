package ru.yandex.practicum.kafka.telemetry.serialization;

import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

public final class AvroSerializer implements Serializer<SpecificRecordBase> {
    @Override
    public byte[] serialize(String topic, SpecificRecordBase event) {
        if (event == null) {
            return null;
        }
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(output, null);
        SpecificDatumWriter<SpecificRecordBase> writer =
                new SpecificDatumWriter<>(event.getSchema(), event.getSpecificData());
        try {
            writer.write(event, encoder);
            encoder.flush();
            return output.toByteArray();
        } catch (IOException e) {
            throw new SerializationException("Не удалось записать Avro-событие для топика " + topic, e);
        }
    }
}
