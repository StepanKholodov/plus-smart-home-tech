package ru.yandex.practicum.telemetry.aggregator;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.AvroDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Map;

@Component
@RequiredArgsConstructor
class SnapshotRecovery {
    private final KafkaProperties properties;

    // После перезапуска или смены владельца партиции восстанавливаем подтверждённые снимки.
    void restore(String topic, SnapshotStore store) {
        Map<String, Object> config = properties.buildConsumerProperties(null);
        config.remove(ConsumerConfig.GROUP_ID_CONFIG);
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, "snapshot-recovery");
        try (KafkaConsumer<String, SensorsSnapshotAvro> reader = new KafkaConsumer<>(config,
                new StringDeserializer(), new AvroDeserializer<>(SensorsSnapshotAvro.class))) {
            List<TopicPartition> partitions = reader.partitionsFor(topic).stream()
                    .map(info -> new TopicPartition(topic, info.partition())).toList();
            reader.assign(partitions);
            reader.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = reader.endOffsets(partitions);
            store.clear();
            while (partitions.stream().anyMatch(partition -> reader.position(partition) < end.get(partition))) {
                for (ConsumerRecord<String, SensorsSnapshotAvro> record : reader.poll(Duration.ofMillis(500))) {
                    store.save(record.value());
                }
            }
        }
    }
}
