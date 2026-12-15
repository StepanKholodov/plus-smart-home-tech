package ru.yandex.practicum.telemetry.aggregator;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Component
class SnapshotStore {
    private final Map<String, Map<String, SensorStateAvro>> byHub = new HashMap<>();

    Optional<SensorsSnapshotAvro> next(SensorEventAvro event) {
        Map<String, SensorStateAvro> sensors = byHub.getOrDefault(event.getHubId(), Map.of());
        SensorStateAvro previous = sensors.get(event.getId());
        if (previous != null) {
            if (event.getTimestamp().isBefore(previous.getTimestamp())) {
                return Optional.empty();
            }
            if (previous.getData().equals(event.getPayload())) {
                observe(event);
                return Optional.empty();
            }
        }

        Map<String, SensorStateAvro> updated = new HashMap<>(sensors);
        updated.put(event.getId(), new SensorStateAvro(event.getTimestamp(), event.getPayload()));
        return Optional.of(new SensorsSnapshotAvro(
                event.getHubId(),
                event.getTimestamp(),
                Collections.unmodifiableMap(updated)
        ));
    }

    void save(SensorsSnapshotAvro snapshot) {
        if (snapshot == null) {
            return;
        }
        byHub.put(snapshot.getHubId(), new HashMap<>(snapshot.getSensorsState()));
    }

    void observe(SensorEventAvro event) {
        if (event == null) {
            return;
        }
        Map<String, SensorStateAvro> sensors = byHub.get(event.getHubId());
        if (sensors == null) {
            return;
        }
        SensorStateAvro saved = sensors.get(event.getId());
        if (saved != null
                && event.getTimestamp().isAfter(saved.getTimestamp())
                && saved.getData().equals(event.getPayload())) {
            sensors.put(event.getId(), new SensorStateAvro(event.getTimestamp(), saved.getData()));
        }
    }

    void clear() {
        byHub.clear();
    }
}
