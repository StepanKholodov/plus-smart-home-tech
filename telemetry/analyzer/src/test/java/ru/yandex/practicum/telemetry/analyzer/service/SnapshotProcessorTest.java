package ru.yandex.practicum.telemetry.analyzer.service;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.WakeupException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.client.HubRouterClient;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioEvaluator.Command;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro.ACTIVATE;
import static ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro.INVERSE;

@ExtendWith(MockitoExtension.class)
class SnapshotProcessorTest {
    private static final String TOPIC = "telemetry.snapshots.v1";
    private static final SensorsSnapshotAvro SNAPSHOT =
            new SensorsSnapshotAvro("hub-1", Instant.EPOCH, Map.of());

    @Mock
    private Consumer<String, SensorsSnapshotAvro> consumer;
    @Mock
    private ScenarioEvaluator evaluator;
    @Mock
    private HubRouterClient router;

    private SnapshotProcessor processor;

    @BeforeEach
    void setUp() {
        processor = new SnapshotProcessor(consumer, evaluator, router, TOPIC, Duration.ofMillis(500));
    }

    @Test
    void retainsConfirmedCommandUntilOffsetIsCommitted() {
        TopicPartition partition = new TopicPartition(TOPIC, 0);
        ConsumerRecord<String, SensorsSnapshotAvro> record = new ConsumerRecord<>(TOPIC, 0, 10L, "hub-1", SNAPSHOT);
        ConsumerRecords<String, SensorsSnapshotAvro> batch = new ConsumerRecords<>(Map.of(partition, List.of(record)));
        Map<TopicPartition, OffsetAndMetadata> next = Map.of(partition, new OffsetAndMetadata(11));
        Command command = command("hub-1", "night", 1L, "lamp", INVERSE, null);
        when(evaluator.evaluate(SNAPSHOT)).thenReturn(List.of(command));
        doThrow(new TimeoutException("commit failed")).doNothing().when(consumer).commitSync(next);
        when(consumer.poll(Duration.ofMillis(500)))
                .thenReturn(batch)
                .thenReturn(batch)
                .thenAnswer(invocation -> {
                    processor.stop();
                    throw new WakeupException();
                });

        processor.start();

        verify(consumer).subscribe(List.of(TOPIC), processor);
        verify(consumer).seek(partition, 10L);
        verify(consumer, times(2)).commitSync(next);
        verify(evaluator, times(2)).evaluate(SNAPSHOT);
        verify(router).send(command);
        verify(consumer).close(Duration.ofSeconds(5));
    }

    @Test
    void skipsConfirmedActionOnRetryEvenWhenRecreatedWithDifferentActionIdAndClearsAfterSuccess() {
        Command inverseOld = command("hub-1", "night", 6L, "lamp-a", INVERSE, null);
        Command activateOld = command("hub-1", "night", 7L, "lamp-b", ACTIVATE, null);
        Command inverseNew = command("hub-1", "night", 8L, "lamp-a", INVERSE, null);
        Command activateNew = command("hub-1", "night", 9L, "lamp-b", ACTIVATE, null);

        when(evaluator.evaluate(SNAPSHOT))
                .thenReturn(List.of(inverseOld, activateOld))
                .thenReturn(List.of(inverseNew, activateNew))
                .thenReturn(List.of(inverseNew, activateNew));

        List<String> successfulTargets = new ArrayList<>();
        boolean[] failActivateOnce = new boolean[]{true};
        doAnswer(invocation -> {
            Command cmd = invocation.getArgument(0);
            if ("lamp-b".equals(cmd.action().getSensorId()) && failActivateOnce[0]) {
                failActivateOnce[0] = false;
                throw new IllegalStateException("gRPC unavailable");
            }
            successfulTargets.add(cmd.action().getSensorId());
            return null;
        }).when(router).send(any(Command.class));

        ConsumerRecord<String, SensorsSnapshotAvro> offset10 = new ConsumerRecord<>(TOPIC, 0, 10L, "hub-1", SNAPSHOT);
        assertThatThrownBy(() -> processor.process(offset10))
                .isInstanceOf(IllegalStateException.class);

        processor.process(offset10);
        assertThat(successfulTargets).containsExactly("lamp-a", "lamp-b");

        ConsumerRecord<String, SensorsSnapshotAvro> offset11 = new ConsumerRecord<>(TOPIC, 0, 11L, "hub-1", SNAPSHOT);
        processor.process(offset11);
        assertThat(successfulTargets).containsExactly("lamp-a", "lamp-b", "lamp-a", "lamp-b");
    }

    @Test
    void preservesMultiplicityWhenScenarioContainsTwoIdenticalActions() {
        Command firstInverse = command("hub-1", "double-toggle", 1L, "lamp-a", INVERSE, null);
        Command secondInverse = command("hub-1", "double-toggle", 2L, "lamp-a", INVERSE, null);
        Command activateB = command("hub-1", "double-toggle", 3L, "lamp-b", ACTIVATE, null);

        when(evaluator.evaluate(SNAPSHOT))
                .thenReturn(List.of(firstInverse, secondInverse, activateB));

        List<String> executed = new ArrayList<>();
        int[] attemptsOnInverse = new int[]{0};
        boolean[] failBOnce = new boolean[]{true};
        doAnswer(invocation -> {
            Command cmd = invocation.getArgument(0);
            if ("lamp-a".equals(cmd.action().getSensorId())) {
                attemptsOnInverse[0]++;
                if (attemptsOnInverse[0] == 2) {
                    throw new IllegalStateException("second inverse failed");
                }
            } else if (failBOnce[0]) {
                failBOnce[0] = false;
                throw new IllegalStateException("activate B failed");
            }
            executed.add(cmd.action().getSensorId());
            return null;
        }).when(router).send(any(Command.class));

        ConsumerRecord<String, SensorsSnapshotAvro> record = new ConsumerRecord<>(TOPIC, 0, 20L, "hub-1", SNAPSHOT);
        assertThatThrownBy(() -> processor.process(record)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> processor.process(record)).isInstanceOf(IllegalStateException.class);
        processor.process(record);

        assertThat(executed).containsExactly("lamp-a", "lamp-a", "lamp-b");
    }

    @Test
    void sendsNoCommandsWhenScenarioIsRemovedBeforeRetry() {
        Command inverseA = command("hub-1", "temp-rule", 10L, "lamp-a", INVERSE, null);
        Command activateB = command("hub-1", "temp-rule", 11L, "lamp-b", ACTIVATE, null);

        when(evaluator.evaluate(SNAPSHOT))
                .thenReturn(List.of(inverseA, activateB))
                .thenReturn(List.of());

        doAnswer(invocation -> {
            Command cmd = invocation.getArgument(0);
            if ("lamp-b".equals(cmd.action().getSensorId())) {
                throw new IllegalStateException("router failure");
            }
            return null;
        }).when(router).send(any(Command.class));

        ConsumerRecord<String, SensorsSnapshotAvro> record = new ConsumerRecord<>(TOPIC, 0, 30L, "hub-1", SNAPSHOT);
        assertThatThrownBy(() -> processor.process(record)).isInstanceOf(IllegalStateException.class);

        processor.process(record);
        verify(router, times(2)).send(any(Command.class));
    }

    @Test
    void isolatesPartitionsAndClearsProgressOnRevocation() {
        Command inverseA = command("hub-1", "night", 1L, "lamp-a", INVERSE, null);
        Command activateB = command("hub-1", "night", 2L, "lamp-b", ACTIVATE, null);

        when(evaluator.evaluate(SNAPSHOT))
                .thenReturn(List.of(inverseA, activateB))
                .thenReturn(List.of(inverseA))
                .thenReturn(List.of(inverseA, activateB))
                .thenReturn(List.of(inverseA, activateB));

        List<String> executed = new ArrayList<>();
        int[] bFailuresRemaining = new int[]{2};
        doAnswer(invocation -> {
            Command cmd = invocation.getArgument(0);
            if ("lamp-b".equals(cmd.action().getSensorId()) && bFailuresRemaining[0] > 0) {
                bFailuresRemaining[0]--;
                throw new IllegalStateException("router failure");
            }
            executed.add(cmd.action().getSensorId());
            return null;
        }).when(router).send(any(Command.class));

        ConsumerRecord<String, SensorsSnapshotAvro> partition0 = new ConsumerRecord<>(TOPIC, 0, 5L, "hub-1", SNAPSHOT);
        ConsumerRecord<String, SensorsSnapshotAvro> partition1 = new ConsumerRecord<>(TOPIC, 1, 5L, "hub-1", SNAPSHOT);

        assertThatThrownBy(() -> processor.process(partition0)).isInstanceOf(IllegalStateException.class);
        processor.process(partition1);
        assertThat(executed).containsExactly("lamp-a", "lamp-a");

        assertThatThrownBy(() -> processor.process(partition0)).isInstanceOf(IllegalStateException.class);
        assertThat(executed).containsExactly("lamp-a", "lamp-a");

        processor.onPartitionsRevoked(List.of(new TopicPartition(TOPIC, 0)));
        processor.process(partition0);
        assertThat(executed).containsExactly("lamp-a", "lamp-a", "lamp-a", "lamp-b");
    }

    private static Command command(String hubId, String scenarioName, Long actionId,
                                   String sensorId, ActionTypeAvro type, Integer value) {
        Action action = new Action(1L, sensorId, type, value);
        ReflectionTestUtils.setField(action, "id", actionId);
        return new Command(hubId, scenarioName, action);
    }
}
