package ru.yandex.practicum.telemetry.analyzer.service;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;

@Component
class ConditionMatcher {
    boolean matches(Condition condition, SensorStateAvro state) {
        if (state == null || condition.getValue() == null) {
            return false;
        }
        Integer actual = readValue(condition.getType(), state.getData());
        if (actual == null) {
            return false;
        }
        int expected = condition.getValue();
        return switch (condition.getOperation()) {
            case EQUALS -> actual == expected;
            case GREATER_THAN -> actual > expected;
            case LOWER_THAN -> actual < expected;
        };
    }

    private Integer readValue(ConditionTypeAvro type, Object data) {
        return switch (type) {
            case MOTION -> data instanceof MotionSensorAvro sensor ? toInt(sensor.getMotion()) : null;
            case SWITCH -> data instanceof SwitchSensorAvro sensor ? toInt(sensor.getState()) : null;
            case LUMINOSITY -> data instanceof LightSensorAvro sensor ? sensor.getLuminosity() : null;
            case HUMIDITY -> data instanceof ClimateSensorAvro sensor ? sensor.getHumidity() : null;
            case CO2LEVEL -> data instanceof ClimateSensorAvro sensor ? sensor.getCo2Level() : null;
            case TEMPERATURE -> switch (data) {
                case ClimateSensorAvro sensor -> sensor.getTemperatureC();
                case TemperatureSensorAvro sensor -> sensor.getTemperatureC();
                case null, default -> null;
            };
        };
    }

    private int toInt(boolean flag) {
        return flag ? 1 : 0;
    }
}
