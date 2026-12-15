package ru.yandex.practicum.telemetry.aggregator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SnapshotPublisherTest {
    @Mock
    private KafkaTemplate<String, SensorsSnapshotAvro> producer;
    @Mock
    private SnapshotRecovery recovery;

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
}
