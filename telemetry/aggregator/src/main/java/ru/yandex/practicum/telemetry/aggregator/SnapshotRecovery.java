package ru.yandex.practicum.telemetry.aggregator;

import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.AvroDeserializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

@Component
class SnapshotRecovery {
    private final Supplier<Consumer<String, SensorsSnapshotAvro>> snapshotConsumers;
    private final Supplier<Consumer<String, SensorEventAvro>> sensorConsumers;

    @Autowired
    SnapshotRecovery(KafkaProperties properties) {
        this(
                () -> createConsumer(properties, "snapshot-recovery", SensorsSnapshotAvro.class),
                () -> createConsumer(properties, "snapshot-recovery-sensors", SensorEventAvro.class)
        );
    }

    SnapshotRecovery(Supplier<Consumer<String, SensorsSnapshotAvro>> snapshotConsumers,
                     Supplier<Consumer<String, SensorEventAvro>> sensorConsumers) {
        this.snapshotConsumers = snapshotConsumers;
        this.sensorConsumers = sensorConsumers;
    }

    // После перезапуска или смены владельца партиции восстанавливаем подтверждённые снимки и повторы.
    void restore(String snapshotsTopic, SnapshotStore store, Map<TopicPartition, Long> assignments) {
        store.clear();
        try (Consumer<String, SensorsSnapshotAvro> reader = snapshotConsumers.get()) {
            List<PartitionInfo> infos = reader.partitionsFor(snapshotsTopic);
            List<TopicPartition> partitions = infos == null ? List.of() : infos.stream()
                    .map(info -> new TopicPartition(snapshotsTopic, info.partition()))
                    .toList();
            if (!partitions.isEmpty()) {
                replay(reader, positiveTargets(reader.endOffsets(partitions)), store::save);
            }
        }

        Map<TopicPartition, Long> assignedTargets = positiveTargets(assignments);
        if (!assignedTargets.isEmpty()) {
            try (Consumer<String, SensorEventAvro> reader = sensorConsumers.get()) {
                Map<TopicPartition, Long> endOffsets = reader.endOffsets(assignedTargets.keySet());
                Map<TopicPartition, Long> clamped = new HashMap<>();
                for (Map.Entry<TopicPartition, Long> entry : assignedTargets.entrySet()) {
                    long limit = Math.min(entry.getValue(), endOffsets.getOrDefault(entry.getKey(), 0L));
                    if (limit > 0L) {
                        clamped.put(entry.getKey(), limit);
                    }
                }
                replay(reader, clamped, store::observe);
            }
        }
    }

    private static Map<TopicPartition, Long> positiveTargets(Map<TopicPartition, Long> offsets) {
        Map<TopicPartition, Long> result = new HashMap<>();
        for (Map.Entry<TopicPartition, Long> entry : offsets.entrySet()) {
            if (entry.getValue() != null && entry.getValue() > 0L) {
                result.put(entry.getKey(), entry.getValue());
            }
        }
        return result;
    }

    private static <T> void replay(Consumer<String, T> reader,
                                   Map<TopicPartition, Long> limits,
                                   RecordHandler<T> handler) {
        if (limits.isEmpty()) {
            return;
        }
        Set<TopicPartition> partitions = limits.keySet();
        reader.assign(partitions);
        reader.seekToBeginning(partitions);
        pauseCompleted(reader, limits);
        while (partitions.stream().anyMatch(partition -> reader.position(partition) < limits.get(partition))) {
            for (ConsumerRecord<String, T> record : reader.poll(Duration.ofMillis(500))) {
                TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                Long limit = limits.get(partition);
                if (limit != null && record.offset() < limit && record.value() != null) {
                    handler.handle(record.value());
                }
            }
            pauseCompleted(reader, limits);
        }
    }

    private static <T> void pauseCompleted(Consumer<String, T> reader, Map<TopicPartition, Long> limits) {
        Set<TopicPartition> paused = reader.paused();
        List<TopicPartition> completed = limits.keySet().stream()
                .filter(partition -> !paused.contains(partition) && reader.position(partition) >= limits.get(partition))
                .toList();
        if (!completed.isEmpty()) {
            reader.pause(completed);
        }
    }

    private static <T extends SpecificRecordBase> Consumer<String, T> createConsumer(
            KafkaProperties properties, String clientId, Class<T> type) {
        Map<String, Object> config = properties.buildConsumerProperties(null);
        config.remove(ConsumerConfig.GROUP_ID_CONFIG);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        return new KafkaConsumer<>(config, new StringDeserializer(), new AvroDeserializer<>(type));
    }

    @FunctionalInterface
    private interface RecordHandler<T> {
        void handle(T value);
    }
}
