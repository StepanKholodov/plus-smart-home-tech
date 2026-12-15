package ru.yandex.practicum.telemetry.collector.service;

import lombok.RequiredArgsConstructor;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.telemetry.collector.config.KafkaSettings;
import ru.yandex.practicum.telemetry.collector.model.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.SensorEvent;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
public class EventPublisher {
    private final Producer<String, SpecificRecordBase> producer;
    private final KafkaSettings settings;

    public CompletableFuture<Void> publish(SensorEvent event) {
        return publish(EventMapper.toAvro(event));
    }

    public CompletableFuture<Void> publish(HubEvent event) {
        return publish(EventMapper.toAvro(event));
    }

    public CompletableFuture<Void> publish(SensorEventAvro event) {
        return send(settings.sensorsTopic(), event.getHubId(), event.getTimestamp(), event);
    }

    public CompletableFuture<Void> publish(HubEventAvro event) {
        return send(settings.hubsTopic(), event.getHubId(), event.getTimestamp(), event);
    }

    private CompletableFuture<Void> send(String topic, String hubId, Instant time, SpecificRecordBase value) {
        long timestamp = time.toEpochMilli();
        // Для дат до 1970 года Kafka ставит своё время записи, а Avro сохраняет исходную дату события.
        Long recordTimestamp = timestamp >= 0 ? timestamp : null;
        ProducerRecord<String, SpecificRecordBase> record =
                new ProducerRecord<>(topic, null, recordTimestamp, hubId, value);
        CompletableFuture<Void> acknowledged = new CompletableFuture<>();
        producer.send(record, (metadata, error) -> {
            if (error == null) {
                acknowledged.complete(null);
            } else {
                acknowledged.completeExceptionally(error);
            }
        });
        return acknowledged;
    }
}
