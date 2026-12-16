package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;
import ru.yandex.practicum.telemetry.analyzer.repository.ActionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
public class ScenarioEvaluator {
    private final ScenarioRepository scenarios;
    private final ConditionRepository conditions;
    private final ActionRepository actions;
    private final ConditionMatcher matcher;

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
    public List<Command> evaluate(SensorsSnapshotAvro snapshot) {
        List<Scenario> candidates = scenarios.findAllByHubIdOrderById(snapshot.getHubId());
        if (candidates.isEmpty()) {
            return List.of();
        }

        List<Long> ids = candidates.stream().map(Scenario::getId).toList();
        Map<Long, List<Condition>> byScenario = conditions.findAllByScenarioIdInOrderById(ids).stream()
                .collect(Collectors.groupingBy(Condition::getScenarioId));
        Map<Long, String> matched = new LinkedHashMap<>();
        for (Scenario scenario : candidates) {
            List<Condition> rules = byScenario.getOrDefault(scenario.getId(), List.of());
            if (!rules.isEmpty() && rules.stream().allMatch(rule ->
                    matcher.matches(rule, snapshot.getSensorsState().get(rule.getSensorId())))) {
                matched.put(scenario.getId(), scenario.getName());
            }
        }
        if (matched.isEmpty()) {
            return List.of();
        }

        return actions.findAllByScenarioIdInOrderById(matched.keySet()).stream()
                .map(action -> new Command(snapshot.getHubId(), matched.get(action.getScenarioId()), action))
                .toList();
    }

    public record Command(String hubId, String scenarioName, Action action) {
    }
}
