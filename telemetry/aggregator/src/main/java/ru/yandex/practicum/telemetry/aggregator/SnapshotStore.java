package ru.yandex.practicum.telemetry.aggregator;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Component
class SnapshotStore {
    private final Map<String, SensorsSnapshotAvro> byHub = new HashMap<>();

    Optional<SensorsSnapshotAvro> next(SensorEventAvro event) {
        SensorsSnapshotAvro current = byHub.get(event.getHubId());
        Map<String, SensorStateAvro> sensors = current == null ? Map.of() : current.getSensorsState();
        SensorStateAvro previous = sensors.get(event.getId());
        if (previous != null && (event.getTimestamp().isBefore(previous.getTimestamp())
                || previous.getData().equals(event.getPayload()))) {
            return Optional.empty();
        }

        Map<String, SensorStateAvro> updated = new HashMap<>(sensors);
        updated.put(event.getId(), new SensorStateAvro(event.getTimestamp(), event.getPayload()));
        return Optional.of(new SensorsSnapshotAvro(event.getHubId(), event.getTimestamp(), updated));
    }

    void save(SensorsSnapshotAvro snapshot) {
        byHub.put(snapshot.getHubId(), snapshot);
    }

    void clear() {
        byHub.clear();
    }
}
