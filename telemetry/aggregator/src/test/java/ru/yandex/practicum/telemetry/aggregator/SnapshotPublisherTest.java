package ru.yandex.practicum.telemetry.aggregator;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerSeekAware.ConsumerSeekCallback;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SnapshotPublisherTest {
    @Mock
    private KafkaTemplate<String, SensorsSnapshotAvro> producer;
    @Mock
    private SnapshotRecovery recovery;
    @Mock
    private ConsumerSeekCallback seekCallback;

    @Test
    void retriesFailedSendAndIgnoresDuplicateAfterConfirmation() {
        SnapshotPublisher publisher = new SnapshotPublisher(new SnapshotStore(), recovery, producer, "snapshots");
        SensorEventAvro event = new SensorEventAvro("id", "hub", Instant.EPOCH, new SwitchSensorAvro(true));
        when(producer.send(eq("snapshots"), eq("hub"), any(SensorsSnapshotAvro.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException()))
                .thenReturn(CompletableFuture.completedFuture(null));

        assertThatThrownBy(() -> publisher.process(event)).isInstanceOf(CompletionException.class);
        publisher.process(event);
        publisher.process(event);
        verify(producer, times(2)).send(eq("snapshots"), eq("hub"), any(SensorsSnapshotAvro.class));
    }

    @Test
    void dropsStaleChangeAfterDuplicateAndRetriesEqualTimestampChangeOnSendFailure() {
        SnapshotPublisher publisher = new SnapshotPublisher(new SnapshotStore(), recovery, producer, "snapshots");
        Instant t1 = Instant.ofEpochMilli(1);
        Instant t2 = Instant.ofEpochMilli(2);
        Instant t3 = Instant.ofEpochMilli(3);

        when(producer.send(eq("snapshots"), eq("hub"), any(SensorsSnapshotAvro.class)))
                .thenReturn(CompletableFuture.completedFuture(null))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException()))
                .thenReturn(CompletableFuture.completedFuture(null));

        publisher.process(new SensorEventAvro("s", "hub", t1, new SwitchSensorAvro(true)));
        publisher.process(new SensorEventAvro("s", "hub", t3, new SwitchSensorAvro(true)));
        publisher.process(new SensorEventAvro("s", "hub", t2, new SwitchSensorAvro(false)));

        SensorEventAvro changeAtT3 = new SensorEventAvro("s", "hub", t3, new SwitchSensorAvro(false));
        assertThatThrownBy(() -> publisher.process(changeAtT3)).isInstanceOf(CompletionException.class);
        publisher.process(changeAtT3);
        publisher.process(changeAtT3);

        verify(producer, times(3)).send(eq("snapshots"), eq("hub"), any(SensorsSnapshotAvro.class));
    }

    @Test
    void passesAssignedPartitionsToRecoveryWithoutAlteringOffsets() {
        SnapshotStore store = new SnapshotStore();
        SnapshotPublisher publisher = new SnapshotPublisher(store, recovery, producer, "snapshots");
        Map<TopicPartition, Long> assignments = Map.of(new TopicPartition("sensors", 0), 4L);

        publisher.onPartitionsAssigned(Map.of(), seekCallback);
        verify(recovery, never()).restore(any(), any(), any());

        publisher.onPartitionsAssigned(assignments, seekCallback);
        verify(recovery).restore("snapshots", store, assignments);
        verifyNoInteractions(seekCallback);
    }
}
