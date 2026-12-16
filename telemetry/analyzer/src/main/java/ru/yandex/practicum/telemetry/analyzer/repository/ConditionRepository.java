package ru.yandex.practicum.telemetry.analyzer.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;

import java.util.Collection;
import java.util.List;

public interface ConditionRepository extends JpaRepository<Condition, Long> {
    List<Condition> findAllByScenarioIdInOrderById(Collection<Long> ids);

    List<Condition> findAllBySensorId(String sensorId);

    void deleteAllByScenarioIdIn(Collection<Long> ids);
}
