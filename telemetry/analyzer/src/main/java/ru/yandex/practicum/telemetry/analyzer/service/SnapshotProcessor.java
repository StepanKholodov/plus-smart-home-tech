package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.client.HubRouterClient;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioEvaluator.Command;

@Service
@RequiredArgsConstructor
public class SnapshotProcessor {
    private final ScenarioEvaluator evaluator;
    private final HubRouterClient router;

    @KafkaListener(topics = "${telemetry.topics.snapshots}", groupId = "${telemetry.groups.snapshots}",
            properties = "value.deserializer=ru.yandex.practicum.kafka.telemetry.serialization.SensorsSnapshotDeserializer")
    public void process(SensorsSnapshotAvro snapshot) {
        for (Command command : evaluator.evaluate(snapshot)) {
            router.send(command);
        }
    }
}
