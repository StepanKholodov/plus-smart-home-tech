package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.client.HubRouterClient;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioEvaluator.Command;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
@RequiredArgsConstructor
public class SnapshotProcessor implements ConsumerSeekAware {
    private final ScenarioEvaluator evaluator;
    private final HubRouterClient router;
    private final Map<TopicPartition, OffsetProgress> retryProgress = new ConcurrentHashMap<>();

    @KafkaListener(topics = "${telemetry.topics.snapshots}", groupId = "${telemetry.groups.snapshots}",
            properties = "value.deserializer=ru.yandex.practicum.kafka.telemetry.serialization.SensorsSnapshotDeserializer")
    public void process(ConsumerRecord<String, SensorsSnapshotAvro> record) {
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
        retryProgress.remove(partition, progress);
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
