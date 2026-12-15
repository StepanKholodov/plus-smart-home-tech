package ru.yandex.practicum.telemetry.collector.service;

import org.apache.avro.specific.SpecificRecordBase;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.collector.model.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.SensorEvent;

final class EventMapper {
    private EventMapper() {
    }

    static SensorEventAvro toAvro(SensorEvent event) {
        SpecificRecordBase payload = switch (event) {
            case SensorEvent.Climate e -> new ClimateSensorAvro(e.getTemperatureC(), e.getHumidity(), e.getCo2Level());
            case SensorEvent.Light e -> new LightSensorAvro(e.getLinkQuality(), e.getLuminosity());
            case SensorEvent.Motion e -> new MotionSensorAvro(e.getLinkQuality(), e.getMotion(), e.getVoltage());
            case SensorEvent.Switch e -> new SwitchSensorAvro(e.getState());
            case SensorEvent.Temperature e -> new TemperatureSensorAvro(e.getTemperatureC(), e.getTemperatureF());
        };
        return new SensorEventAvro(event.getId(), event.getHubId(), event.getTimestamp(), payload);
    }

    static HubEventAvro toAvro(HubEvent event) {
        SpecificRecordBase payload = switch (event) {
            case HubEvent.DeviceAdded e -> new DeviceAddedEventAvro(e.getId(), e.getDeviceType());
            case HubEvent.DeviceRemoved e -> new DeviceRemovedEventAvro(e.getId());
            case HubEvent.ScenarioAdded e -> new ScenarioAddedEventAvro(e.getName(),
                    e.getConditions().stream().map(EventMapper::toAvro).toList(),
                    e.getActions().stream().map(EventMapper::toAvro).toList());
            case HubEvent.ScenarioRemoved e -> new ScenarioRemovedEventAvro(e.getName());
        };
        return new HubEventAvro(event.getHubId(), event.getTimestamp(), payload);
    }

    private static ScenarioConditionAvro toAvro(HubEvent.Condition condition) {
        Integer value = condition.value();
        Object avroValue = value;
        if (value != null && (value == 0 || value == 1)) {
            avroValue = switch (condition.type()) {
                case MOTION, SWITCH -> value == 1;
                default -> value;
            };
        }
        return new ScenarioConditionAvro(condition.sensorId(), condition.type(), condition.operation(), avroValue);
    }

    private static DeviceActionAvro toAvro(HubEvent.Action action) {
        return new DeviceActionAvro(action.sensorId(), action.type(), action.value());
    }
}
