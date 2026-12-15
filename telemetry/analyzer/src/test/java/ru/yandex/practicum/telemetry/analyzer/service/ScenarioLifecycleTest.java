package ru.yandex.practicum.telemetry.analyzer.service;

import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.analyzer.repository.ActionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.SensorRepository;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioEvaluator.Command;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro.ACTIVATE;
import static ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro.SET_VALUE;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.EQUALS;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.GREATER_THAN;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro.LOWER_THAN;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.SWITCH;
import static ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro.TEMPERATURE;
import static ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro.SWITCH_SENSOR;
import static ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro.TEMPERATURE_SENSOR;

@DataJpaTest(showSql = false, properties = {
        "spring.datasource.url=jdbc:h2:mem:scenarios;MODE=PostgreSQL;NON_KEYWORDS=VALUE",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.sql.init.mode=never"
})
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({HubEventProcessor.class, ScenarioEvaluator.class, ConditionMatcher.class})
class ScenarioLifecycleTest {
    private static final Instant TIME = Instant.EPOCH;
    @Autowired
    private EntityManager entityManager;
    @Autowired
    private HubEventProcessor events;
    @Autowired
    private ScenarioEvaluator evaluator;
    @Autowired
    private ScenarioRepository scenarios;
    @Autowired
    private ConditionRepository conditions;
    @Autowired
    private ActionRepository actions;
    @Autowired
    private SensorRepository sensors;

    @BeforeEach
    void registerDevices() {
        process("home", new DeviceAddedEventAvro("thermometer", TEMPERATURE_SENSOR));
        process("home", new DeviceAddedEventAvro("switch", SWITCH_SENSOR));
        process("home", new DeviceAddedEventAvro("lamp", SWITCH_SENSOR));
        process("other", new DeviceAddedEventAvro("outside", SWITCH_SENSOR));
    }

    @Test
    void requiresEveryConditionEvenForTwoThresholdsOnOneSensor() {
        process("home", scenario("lamp"));
        SensorsSnapshotAvro incomplete = new SensorsSnapshotAvro("home", TIME,
                Map.of("thermometer", new SensorStateAvro(TIME, new TemperatureSensorAvro(20, 68))));
        assertThat(evaluator.evaluate(incomplete)).isEmpty();
        assertThat(evaluator.evaluate(snapshot("other", 20, true))).isEmpty();
        assertThat(evaluator.evaluate(snapshot("home", 15, true))).isEmpty();
        assertThat(evaluator.evaluate(snapshot("home", 25, true))).isEmpty();
        assertThat(evaluator.evaluate(snapshot("home", 20, false))).isEmpty();

        List<Command> result = evaluator.evaluate(snapshot("home", 20, true));
        assertThat(result).extracting(command -> command.action().getSensorId()).containsExactly("lamp", "switch");
        assertThat(result).extracting(Command::scenarioName).containsOnly("light");
        assertThat(result.getFirst().action().getValue()).isEqualTo(30);
        assertThat(result.getLast().action().getValue()).isNull();
    }

    @Test
    void repeatedEventsAndReplacementDoNotDuplicateRules() {
        process("home", new DeviceAddedEventAvro("switch", SWITCH_SENSOR));
        process("home", scenario("lamp"));
        process("home", scenario("lamp"));
        assertThat(sensors.count()).isEqualTo(4);
        assertThat(scenarios.count()).isOne();
        assertThat(conditions.count()).isEqualTo(3);
        assertThat(actions.count()).isEqualTo(2);

        process("home", new ScenarioAddedEventAvro("light",
                List.of(new ScenarioConditionAvro("switch", SWITCH, EQUALS, false)),
                List.of(new DeviceActionAvro("lamp", ACTIVATE, null))));
        assertThat(conditions.count()).isOne();
        assertThat(actions.count()).isOne();
        assertThat(evaluator.evaluate(snapshot("home", 20, true))).isEmpty();
        assertThat(evaluator.evaluate(snapshot("home", 20, false))).hasSize(1);
    }

    @Test
    void rejectsUnregisteredDevicesAndCrossHubUpdates() {
        process("home", scenario("unknown"));
        assertThat(scenarios.count()).isZero();

        process("home", scenario("lamp"));
        process("home", scenario("outside"));
        process("other", new DeviceAddedEventAvro("lamp", SWITCH_SENSOR));
        process("other", new DeviceRemovedEventAvro("lamp"));
        process("other", new ScenarioRemovedEventAvro("light"));
        assertThat(sensors.existsByIdAndHubId("lamp", "home")).isTrue();
        assertThat(evaluator.evaluate(snapshot("home", 20, true))).extracting(command -> command.action().getSensorId())
                .containsExactly("lamp", "switch");
    }

    @Test
    void deletingScenarioRemovesItsRulesAndPreservesDevices() {
        process("home", scenario("lamp"));
        process("home", new ScenarioRemovedEventAvro("light"));
        process("home", new ScenarioRemovedEventAvro("light"));
        assertThat(scenarios.count()).isZero();
        assertThat(conditions.count()).isZero();
        assertThat(actions.count()).isZero();
        assertThat(sensors.count()).isEqualTo(4);
    }

    @Test
    void deletingDeviceRemovesOnlyAffectedScenarios() {
        process("home", scenario("lamp"));
        process("home", new ScenarioAddedEventAvro("other",
                List.of(new ScenarioConditionAvro("switch", SWITCH, EQUALS, true)),
                List.of(new DeviceActionAvro("switch", ACTIVATE, null))));
        process("home", new DeviceRemovedEventAvro("lamp"));
        process("home", new DeviceRemovedEventAvro("lamp"));
        assertThat(sensors.count()).isEqualTo(3);
        assertThat(scenarios.count()).isOne();
        assertThat(conditions.count()).isOne();
        assertThat(actions.count()).isOne();
        assertThat(evaluator.evaluate(snapshot("home", 20, true))).extracting(Command::scenarioName)
                .containsExactly("other");
    }

    private void process(String hub, Object payload) {
        events.process(new HubEventAvro(hub, TIME, payload));
        entityManager.flush();
        entityManager.clear();
    }

    private ScenarioAddedEventAvro scenario(String lamp) {
        return new ScenarioAddedEventAvro("light", List.of(
                new ScenarioConditionAvro("thermometer", TEMPERATURE, GREATER_THAN, 15),
                new ScenarioConditionAvro("thermometer", TEMPERATURE, LOWER_THAN, 25),
                new ScenarioConditionAvro("switch", SWITCH, EQUALS, true)
        ), List.of(new DeviceActionAvro(lamp, SET_VALUE, 30), new DeviceActionAvro("switch", ACTIVATE, null)));
    }

    private SensorsSnapshotAvro snapshot(String hub, int temperature, boolean on) {
        return new SensorsSnapshotAvro(hub, TIME, Map.of(
                "thermometer", new SensorStateAvro(TIME, new TemperatureSensorAvro(temperature, 68)),
                "switch", new SensorStateAvro(TIME, new SwitchSensorAvro(on))));
    }
}
