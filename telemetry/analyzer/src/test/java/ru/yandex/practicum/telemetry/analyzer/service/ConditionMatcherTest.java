package ru.yandex.practicum.telemetry.analyzer.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;

import java.time.Instant;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.EQUALS;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.GREATER_THAN;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.LOWER_THAN;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.CO2LEVEL;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.HUMIDITY;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.LUMINOSITY;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.MOTION;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.SWITCH;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.TEMPERATURE;

class ConditionMatcherTest {
    private final ConditionMatcher matcher = new ConditionMatcher();

    @ParameterizedTest
    @MethodSource("readings")
    void evaluatesReadings(ConditionTypeAvro type, ConditionOperationAvro operation, int expected,
                           Object data, boolean matches) {
        Condition rule = new Condition(1L, "sensor", type, operation, expected);
        assertThat(matcher.matches(rule, new SensorStateAvro(Instant.EPOCH, data))).isEqualTo(matches);
    }

    @Test
    void requiresBothReadingAndTarget() {
        Condition rule = new Condition(1L, "sensor", SWITCH, EQUALS, 0);
        assertThat(matcher.matches(rule, null)).isFalse();
        Condition noValue = new Condition(1L, "sensor", SWITCH, EQUALS, null);
        SensorStateAvro state = new SensorStateAvro(Instant.EPOCH, new SwitchSensorAvro(false));
        assertThat(matcher.matches(noValue, state)).isFalse();
    }

    private static Stream<Arguments> readings() {
        ClimateSensorAvro climate = new ClimateSensorAvro(20, 50, 900);
        return Stream.of(
                Arguments.of(TEMPERATURE, EQUALS, 20, climate, true),
                Arguments.of(TEMPERATURE, LOWER_THAN, 0, new TemperatureSensorAvro(-1, 30), true),
                Arguments.of(HUMIDITY, GREATER_THAN, 49, climate, true),
                Arguments.of(CO2LEVEL, EQUALS, 900, climate, true),
                Arguments.of(LUMINOSITY, LOWER_THAN, 40, new LightSensorAvro(80, 10), true),
                Arguments.of(MOTION, EQUALS, 1, new MotionSensorAvro(80, true, 30), true),
                Arguments.of(SWITCH, EQUALS, 0, new SwitchSensorAvro(false), true),
                Arguments.of(SWITCH, EQUALS, 1, new SwitchSensorAvro(false), false),
                Arguments.of(TEMPERATURE, EQUALS, 20, new LightSensorAvro(80, 20), false),
                Arguments.of(CO2LEVEL, LOWER_THAN, 900, climate, false),
                Arguments.of(HUMIDITY, GREATER_THAN, 50, climate, false)
        );
    }
}
