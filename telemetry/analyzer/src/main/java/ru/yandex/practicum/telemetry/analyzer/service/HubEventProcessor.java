package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;
import ru.yandex.practicum.telemetry.analyzer.model.Sensor;
import ru.yandex.practicum.telemetry.analyzer.repository.ActionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.SensorRepository;

import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
@Service
@RequiredArgsConstructor
public class HubEventProcessor {
    private final SensorRepository sensors;
    private final ScenarioRepository scenarios;
    private final ConditionRepository conditions;
    private final ActionRepository actions;

    @Transactional
    @KafkaListener(topics = "${telemetry.topics.hubs}", groupId = "${telemetry.groups.hubs}",
            properties = "value.deserializer=ru.yandex.practicum.kafka.telemetry.serialization.HubEventDeserializer")
    public void process(HubEventAvro event) {
        String hubId = event.getHubId();
        switch (event.getPayload()) {
            case DeviceAddedEventAvro added -> addDevice(hubId, added.getId());
            case DeviceRemovedEventAvro removed -> removeDevice(hubId, removed.getId());
            case ScenarioAddedEventAvro added -> saveScenario(hubId, added);
            case ScenarioRemovedEventAvro removed -> scenarios.findByHubIdAndName(hubId, removed.getName())
                    .ifPresent(scenario -> removeScenarios(Set.of(scenario.getId())));
            default -> log.warn("Неизвестный тип события хаба {}", hubId);
        }
    }

    private void addDevice(String hubId, String sensorId) {
        if (!sensors.existsById(sensorId)) {
            sensors.save(new Sensor(sensorId, hubId));
        } else if (!sensors.existsByIdAndHubId(sensorId, hubId)) {
            log.warn("Устройство {} уже зарегистрировано на другом хабе", sensorId);
        }
    }

    private void removeDevice(String hubId, String sensorId) {
        if (!sensors.existsByIdAndHubId(sensorId, hubId)) {
            return;
        }

        // Нельзя оставить работающий сценарий с неполным набором условий или действий.
        Set<Long> dependent = new HashSet<>();
        conditions.findAllBySensorId(sensorId).forEach(condition -> dependent.add(condition.getScenarioId()));
        actions.findAllBySensorId(sensorId).forEach(action -> dependent.add(action.getScenarioId()));
        if (!dependent.isEmpty()) {
            removeScenarios(dependent);
        }
        sensors.deleteById(sensorId);
    }

    private void saveScenario(String hubId, ScenarioAddedEventAvro event) {
        Set<String> sensorIds = Stream.concat(
                event.getConditions().stream().map(ScenarioConditionAvro::getSensorId),
                event.getActions().stream().map(DeviceActionAvro::getSensorId)
        ).collect(Collectors.toSet());
        if (sensors.countByHubIdAndIdIn(hubId, sensorIds) != sensorIds.size()) {
            log.warn("Сценарий {} содержит устройства, не зарегистрированные на хабе {}", event.getName(), hubId);
            return;
        }

        Scenario scenario = scenarios.findByHubIdAndName(hubId, event.getName())
                .orElseGet(() -> scenarios.save(new Scenario(hubId, event.getName())));
        Long id = scenario.getId();
        removeRules(Set.of(id));
        conditions.saveAll(event.getConditions().stream()
                .map(item -> new Condition(id, item.getSensorId(), item.getType(), item.getOperation(),
                        numericValue(item.getValue())))
                .toList());
        actions.saveAll(event.getActions().stream()
                .map(item -> new Action(id, item.getSensorId(), item.getType(), item.getValue()))
                .toList());
    }

    private void removeScenarios(Set<Long> ids) {
        removeRules(ids);
        scenarios.deleteAllById(ids);
    }

    private void removeRules(Set<Long> ids) {
        conditions.deleteAllByScenarioIdIn(ids);
        actions.deleteAllByScenarioIdIn(ids);
    }

    private Integer numericValue(Object value) {
        if (value instanceof Boolean flag) {
            return flag ? 1 : 0;
        }
        return (Integer) value;
    }
}
