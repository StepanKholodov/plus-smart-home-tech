package ru.yandex.practicum.telemetry.collector.controller;

import com.google.protobuf.Timestamp;
import org.apache.avro.specific.SpecificRecordBase;
import ru.yandex.practicum.grpc.telemetry.event.ClimateSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.LightSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.MotionSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.TemperatureSensorProto;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;

final class GrpcEventMapper {
    private GrpcEventMapper() {
    }

    static SensorEventAvro toAvro(SensorEventProto event) {
        SpecificRecordBase payload = switch (event.getPayloadCase()) {
            case MOTION_SENSOR -> {
                MotionSensorProto motion = event.getMotionSensor();
                yield new MotionSensorAvro(motion.getLinkQuality(), motion.getMotion(), motion.getVoltage());
            }
            case TEMPERATURE_SENSOR -> {
                TemperatureSensorProto temp = event.getTemperatureSensor();
                yield new TemperatureSensorAvro(temp.getTemperatureC(), temp.getTemperatureF());
            }
            case LIGHT_SENSOR -> {
                LightSensorProto light = event.getLightSensor();
                yield new LightSensorAvro(light.getLinkQuality(), light.getLuminosity());
            }
            case CLIMATE_SENSOR -> {
                ClimateSensorProto climate = event.getClimateSensor();
                yield new ClimateSensorAvro(climate.getTemperatureC(), climate.getHumidity(), climate.getCo2Level());
            }
            case SWITCH_SENSOR -> new SwitchSensorAvro(event.getSwitchSensor().getState());
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Не переданы показания датчика");
        };
        return new SensorEventAvro(required(event.getId()), required(event.getHubId()),
                event.hasTimestamp() ? timestamp(event.getTimestamp()) : Instant.now(), payload);
    }

    static HubEventAvro toAvro(HubEventProto event) {
        SpecificRecordBase payload = switch (event.getPayloadCase()) {
            case DEVICE_ADDED -> {
                DeviceAddedEventProto device = event.getDeviceAdded();
                yield new DeviceAddedEventAvro(required(device.getId()), DeviceTypeAvro.valueOf(device.getType().name()));
            }
            case DEVICE_REMOVED -> new DeviceRemovedEventAvro(required(event.getDeviceRemoved().getId()));
            case SCENARIO_ADDED -> scenario(event.getScenarioAdded());
            case SCENARIO_REMOVED -> new ScenarioRemovedEventAvro(required(event.getScenarioRemoved().getName()));
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Не передано событие хаба");
        };
        return new HubEventAvro(required(event.getHubId()),
                event.hasTimestamp() ? timestamp(event.getTimestamp()) : Instant.now(), payload);
    }

    private static ScenarioAddedEventAvro scenario(ScenarioAddedEventProto scenario) {
        if (scenario.getConditionCount() == 0 || scenario.getActionCount() == 0) {
            throw new IllegalArgumentException("Сценарий должен содержать условия и действия");
        }
        return new ScenarioAddedEventAvro(required(scenario.getName()),
                scenario.getConditionList().stream().map(GrpcEventMapper::condition).toList(),
                scenario.getActionList().stream().map(GrpcEventMapper::action).toList());
    }

    private static ScenarioConditionAvro condition(ScenarioConditionProto condition) {
        Object value = switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        };
        return new ScenarioConditionAvro(required(condition.getSensorId()),
                ConditionTypeAvro.valueOf(condition.getType().name()),
                ConditionOperationAvro.valueOf(condition.getOperation().name()), value);
    }

    private static DeviceActionAvro action(DeviceActionProto action) {
        return new DeviceActionAvro(required(action.getSensorId()), ActionTypeAvro.valueOf(action.getType().name()),
                action.hasValue() ? action.getValue() : null);
    }

    private static Instant timestamp(Timestamp timestamp) {
        if (timestamp.getNanos() < 0 || timestamp.getNanos() >= 1_000_000_000
                || timestamp.getSeconds() < -62_135_596_800L || timestamp.getSeconds() > 253_402_300_799L) {
            throw new IllegalArgumentException("Некорректная метка времени");
        }
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    private static String required(String value) {
        if (value.isBlank()) {
            throw new IllegalArgumentException("Идентификатор или название не может быть пустым");
        }
        return value;
    }
}
