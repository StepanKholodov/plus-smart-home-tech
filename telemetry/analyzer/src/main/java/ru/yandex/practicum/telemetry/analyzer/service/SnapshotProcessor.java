package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.client.HubRouterClient;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioEvaluator.Command;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
public class SnapshotProcessor extends KafkaProcessor<SensorsSnapshotAvro> implements ConsumerRebalanceListener {
    private final ScenarioEvaluator evaluator;
    private final HubRouterClient router;
    private final Map<TopicPartition, OffsetProgress> retryProgress = new HashMap<>();

    public SnapshotProcessor(Consumer<String, SensorsSnapshotAvro> consumer, ScenarioEvaluator evaluator,
                             HubRouterClient router, @Value("${telemetry.topics.snapshots}") String topic,
                             @Value("${telemetry.poll-timeout}") Duration pollTimeout) {
        super(consumer, topic, pollTimeout);
        this.evaluator = evaluator;
        this.router = router;
    }

    public void start() {
        if (!begin()) {
            return;
        }
        try {
            consumer.subscribe(List.of(topic), this);
            while (isRunning()) {
                processBatch(consumer.poll(pollTimeout));
            }
        } catch (WakeupException e) {
            if (isRunning()) {
                throw e;
            }
        } finally {
            closeConsumer();
        }
    }

    @Override
    void process(ConsumerRecord<String, SensorsSnapshotAvro> record) {
        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
        if (record.value() == null) {
            retryProgress.remove(partition);
            return;
        }

        OffsetProgress progress = retryProgress.compute(partition, (key, previous) ->
                previous != null && previous.offset() == record.offset()
                        ? previous
                        : new OffsetProgress(record.offset(), new HashMap<>()));
        Map<ActionKey, Integer> occurrences = new HashMap<>();
        for (Command command : evaluator.evaluate(record.value())) {
            ActionKey key = ActionKey.from(command);
            int occurrence = occurrences.merge(key, 1, Integer::sum);
            if (occurrence > progress.completed().getOrDefault(key, 0)) {
                router.send(command);
                progress.completed().put(key, occurrence);
            }
        }
    }

    @Override
    void onCommitted(TopicPartition partition) {
        retryProgress.remove(partition);
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        log.info("Назначены партиции снимков {}", partitions);
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            retryProgress.remove(partition);
        }
    }

    private record OffsetProgress(long offset, Map<ActionKey, Integer> completed) {
    }

    private record ActionKey(String hubId, String scenarioName, String sensorId, ActionTypeAvro type, Integer value) {
        static ActionKey from(Command command) {
            Action action = command.action();
            return new ActionKey(
                    command.hubId(),
                    command.scenarioName(),
                    action.getSensorId(),
                    action.getType(),
                    action.getValue()
            );
        }
    }
}
