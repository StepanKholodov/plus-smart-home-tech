package ru.yandex.practicum.telemetry.analyzer.service;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class HubEventProcessorTest {
    private static final String TOPIC = "hubs";
    private static final Duration TIMEOUT = Duration.ofMillis(100);
    @Mock
    private Consumer<String, HubEventAvro> consumer;
    @Mock
    private HubEventService service;
    private HubEventProcessor processor;

    @BeforeEach
    void setUp() {
        processor = new HubEventProcessor(consumer, service, TOPIC, TIMEOUT);
    }

    @Test
    void retriesFromFirstFailureWithoutSkippingRecordsOrReplayingAnotherPartition() {
        TopicPartition first = new TopicPartition(TOPIC, 0);
        TopicPartition second = new TopicPartition(TOPIC, 1);
        ConsumerRecord<String, HubEventAvro> before = record(0, 10);
        ConsumerRecord<String, HubEventAvro> failed = record(0, 11);
        ConsumerRecord<String, HubEventAvro> after = record(0, 12);
        ConsumerRecord<String, HubEventAvro> other = record(1, 21);
        Map<TopicPartition, List<ConsumerRecord<String, HubEventAvro>>> batch = new LinkedHashMap<>();
        batch.put(first, List.of(before, failed, after));
        batch.put(second, List.of(other));
        doNothing().doThrow(new IllegalStateException("DB unavailable")).doNothing()
                .when(service).process(any(HubEventAvro.class));
        when(consumer.poll(TIMEOUT))
                .thenReturn(new ConsumerRecords<>(batch))
                .thenReturn(new ConsumerRecords<>(Map.of(first, List.of(failed, after))))
                .thenAnswer(invocation -> {
                    processor.stop();
                    throw new WakeupException();
                });

        processor.run();

        InOrder calls = inOrder(consumer, service);
        calls.verify(consumer).subscribe(List.of(TOPIC));
        calls.verify(consumer).poll(TIMEOUT);
        calls.verify(service).process(before.value());
        calls.verify(consumer).commitSync(Map.of(first, new OffsetAndMetadata(11)));
        calls.verify(service).process(failed.value());
        calls.verify(consumer).seek(first, 11L);
        calls.verify(service).process(other.value());
        calls.verify(consumer).commitSync(Map.of(second, new OffsetAndMetadata(22)));
        calls.verify(consumer).poll(TIMEOUT);
        calls.verify(service).process(failed.value());
        calls.verify(consumer).commitSync(Map.of(first, new OffsetAndMetadata(12)));
        calls.verify(service).process(after.value());
        calls.verify(consumer).commitSync(Map.of(first, new OffsetAndMetadata(13)));
        calls.verify(consumer).poll(TIMEOUT);
        calls.verify(consumer).wakeup();
        calls.verify(consumer).close(Duration.ofSeconds(5));
        verifyNoMoreInteractions(consumer, service);
    }

    @Test
    void closesConsumerExactlyOnceWhenContextStopsBeforeThreadStarts() {
        processor.shutdown();
        processor.run();

        verify(consumer).close(Duration.ofSeconds(5));
        verifyNoMoreInteractions(consumer);
    }

    @Test
    void closesConsumerWhenPollingFails() {
        when(consumer.poll(TIMEOUT)).thenThrow(new IllegalStateException("poll failed"));

        assertThatThrownBy(processor::run).isInstanceOf(IllegalStateException.class);

        verify(consumer).close(Duration.ofSeconds(5));
    }

    private ConsumerRecord<String, HubEventAvro> record(int partition, long offset) {
        HubEventAvro event = new HubEventAvro("hub", Instant.ofEpochMilli(offset),
                new DeviceRemovedEventAvro("device-" + offset));
        return new ConsumerRecord<>(TOPIC, partition, offset, "hub", event);
    }
}
