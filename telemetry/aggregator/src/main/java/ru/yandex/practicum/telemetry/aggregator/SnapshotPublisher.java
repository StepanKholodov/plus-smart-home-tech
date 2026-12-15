package ru.yandex.practicum.telemetry.aggregator;

import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.Map;
import java.util.Optional;

@Component
class SnapshotPublisher implements ConsumerSeekAware {
    private final SnapshotStore store;
    private final SnapshotRecovery recovery;
    private final KafkaTemplate<String, SensorsSnapshotAvro> producer;
    private final String topic;

    SnapshotPublisher(SnapshotStore store, SnapshotRecovery recovery,
                      KafkaTemplate<String, SensorsSnapshotAvro> producer,
                      @Value("${telemetry.topics.snapshots}") String topic) {
        this.store = store;
        this.recovery = recovery;
        this.producer = producer;
        this.topic = topic;
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        if (!assignments.isEmpty()) {
            recovery.restore(topic, store, assignments);
        }
    }

    @KafkaListener(topics = "${telemetry.topics.sensors}")
    public void process(SensorEventAvro event) {
        Optional<SensorsSnapshotAvro> next = store.next(event);
        if (next.isEmpty()) {
            return;
        }

        SensorsSnapshotAvro snapshot = next.get();
        // При ошибке отправки повторная доставка должна снова сформировать тот же снимок.
        producer.send(topic, snapshot.getHubId(), snapshot).join();
        store.save(snapshot);
    }
}
