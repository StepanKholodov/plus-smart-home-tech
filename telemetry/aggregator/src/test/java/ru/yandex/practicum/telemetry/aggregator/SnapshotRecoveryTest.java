package ru.yandex.practicum.telemetry.aggregator;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class SnapshotRecoveryTest {
    private static final String SNAPSHOTS_TOPIC = "telemetry.snapshots.v1";
    private static final String SENSORS_TOPIC = "telemetry.sensors.v1";

    @Test
    void replaysSensorDuplicatesStrictlyBeforeAssignedPositionWithoutConsumingUncommitted() {
        Instant t1 = Instant.ofEpochMilli(1);
        Instant t2 = Instant.ofEpochMilli(2);
        Instant t3 = Instant.ofEpochMilli(3);
        Instant t4 = Instant.ofEpochMilli(4);
        Instant t10 = Instant.ofEpochMilli(10);

        TopicPartition snapshotsPartition = new TopicPartition(SNAPSHOTS_TOPIC, 0);
        MockConsumer<String, SensorsSnapshotAvro> snapshotConsumer =
                new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        snapshotConsumer.updatePartitions(SNAPSHOTS_TOPIC, List.of(
                new PartitionInfo(SNAPSHOTS_TOPIC, 0, null, new Node[0], new Node[0])
        ));
        snapshotConsumer.updateBeginningOffsets(Map.of(snapshotsPartition, 0L));
        snapshotConsumer.updateEndOffsets(Map.of(snapshotsPartition, 1L));
        SensorsSnapshotAvro published = new SensorsSnapshotAvro("hub", t1,
                Map.of("s", new SensorStateAvro(t1, new SwitchSensorAvro(true))));
        snapshotConsumer.schedulePollTask(() ->
                snapshotConsumer.addRecord(new ConsumerRecord<>(SNAPSHOTS_TOPIC, 0, 0L, "hub", published))
        );

        TopicPartition assignedPartition = new TopicPartition(SENSORS_TOPIC, 0);
        TopicPartition unassignedPartition = new TopicPartition(SENSORS_TOPIC, 1);
        MockConsumer<String, SensorEventAvro> sensorConsumer =
                Mockito.spy(new MockConsumer<>(OffsetResetStrategy.EARLIEST));
        sensorConsumer.updateBeginningOffsets(Map.of(assignedPartition, 0L, unassignedPartition, 0L));
        sensorConsumer.updateEndOffsets(Map.of(assignedPartition, 4L, unassignedPartition, 1L));
        sensorConsumer.schedulePollTask(() -> {
            sensorConsumer.addRecord(new ConsumerRecord<>(SENSORS_TOPIC, 0, 0L, "hub",
                    new SensorEventAvro("s", "hub", t1, new SwitchSensorAvro(true))));
            sensorConsumer.addRecord(new ConsumerRecord<>(SENSORS_TOPIC, 0, 1L, "hub",
                    new SensorEventAvro("s", "hub", t3, new SwitchSensorAvro(true))));
            sensorConsumer.addRecord(new ConsumerRecord<>(SENSORS_TOPIC, 0, 2L, "hub",
                    new SensorEventAvro("s", "hub", t2, new SwitchSensorAvro(false))));
            sensorConsumer.addRecord(new ConsumerRecord<>(SENSORS_TOPIC, 0, 3L, "hub",
                    new SensorEventAvro("s", "hub", t10, new SwitchSensorAvro(true))));
        });

        SnapshotStore store = new SnapshotStore();
        SnapshotRecovery recovery = new SnapshotRecovery(() -> snapshotConsumer, () -> sensorConsumer);
        recovery.restore(SNAPSHOTS_TOPIC, store, Map.of(assignedPartition, 2L));

        assertThat(snapshotConsumer.closed()).isTrue();
        assertThat(sensorConsumer.closed()).isTrue();
        verify(sensorConsumer, never()).commitSync();
        verify(sensorConsumer, never()).commitSync(anyMap());
        verify(sensorConsumer, never()).commitAsync();

        assertThat(store.next(new SensorEventAvro("s", "hub", t2, new SwitchSensorAvro(false)))).isEmpty();
        assertThat(store.next(new SensorEventAvro("s", "hub", t4, new SwitchSensorAvro(false)))).isPresent();
    }

    @Test
    void skipsZeroPositionAndHandlesCompactionTombstonesAndClampedEndOffsets() {
        Instant t1 = Instant.ofEpochMilli(1);
        Instant t3 = Instant.ofEpochMilli(3);

        TopicPartition snapshotsPartition = new TopicPartition(SNAPSHOTS_TOPIC, 0);
        MockConsumer<String, SensorsSnapshotAvro> snapshotConsumer =
                new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        snapshotConsumer.updatePartitions(SNAPSHOTS_TOPIC, List.of(
                new PartitionInfo(SNAPSHOTS_TOPIC, 0, null, new Node[0], new Node[0])
        ));
        snapshotConsumer.updateBeginningOffsets(Map.of(snapshotsPartition, 0L));
        snapshotConsumer.updateEndOffsets(Map.of(snapshotsPartition, 2L));
        SensorsSnapshotAvro published = new SensorsSnapshotAvro("hub", t1,
                Map.of("s", new SensorStateAvro(t1, new SwitchSensorAvro(true))));
        snapshotConsumer.schedulePollTask(() -> {
            snapshotConsumer.addRecord(new ConsumerRecord<>(SNAPSHOTS_TOPIC, 0, 0L, "hub", published));
            snapshotConsumer.addRecord(new ConsumerRecord<>(SNAPSHOTS_TOPIC, 0, 1L, "old-hub", null));
        });

        TopicPartition zeroPartition = new TopicPartition(SENSORS_TOPIC, 0);
        TopicPartition clampedPartition = new TopicPartition(SENSORS_TOPIC, 1);
        MockConsumer<String, SensorEventAvro> sensorConsumer =
                new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        sensorConsumer.updateBeginningOffsets(Map.of(zeroPartition, 0L, clampedPartition, 0L));
        sensorConsumer.updateEndOffsets(Map.of(zeroPartition, 2L, clampedPartition, 1L));
        sensorConsumer.schedulePollTask(() ->
                sensorConsumer.addRecord(new ConsumerRecord<>(SENSORS_TOPIC, 1, 0L, "hub",
                        new SensorEventAvro("s", "hub", t3, new SwitchSensorAvro(true))))
        );

        SnapshotStore store = new SnapshotStore();
        SnapshotRecovery recovery = new SnapshotRecovery(() -> snapshotConsumer, () -> sensorConsumer);
        recovery.restore(SNAPSHOTS_TOPIC, store, Map.of(zeroPartition, 0L, clampedPartition, 5L));

        assertThat(store.next(new SensorEventAvro("s", "hub", Instant.ofEpochMilli(2), new SwitchSensorAvro(false))))
                .isEmpty();
    }
}
