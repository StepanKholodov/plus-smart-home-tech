package ru.yandex.practicum.telemetry.collector.controller;

import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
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
import ru.yandex.practicum.kafka.telemetry.serialization.AvroSerializer;
import ru.yandex.practicum.telemetry.collector.config.JacksonConfig;
import ru.yandex.practicum.telemetry.collector.config.KafkaSettings;
import ru.yandex.practicum.telemetry.collector.service.EventPublisher;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventController.class)
@Import({EventPublisher.class, JacksonConfig.class, EventControllerTest.ProducerConfig.class})
@EnableConfigurationProperties(KafkaSettings.class)
class EventControllerTest {
    private static final Instant TIMESTAMP = Instant.parse("2026-01-10T12:13:14.567Z");
    private static final String SWITCH_EVENT = """
            {"type":"SWITCH_SENSOR_EVENT","hubId":"hub","id":"device","state":false}
            """;
    private static final String TIMED_SWITCH_EVENT = """
            {"type":"SWITCH_SENSOR_EVENT","hubId":"hub","id":"device","state":false,"timestamp":%s}
            """;
    private static final String LIGHT_EVENT = """
            {"type":"LIGHT_SENSOR_EVENT","hubId":"hub","id":"light","linkQuality":75,"luminosity":59}
            """;

    @Autowired
    private MockMvc mvc;
    @Autowired
    private MockProducer<String, SpecificRecordBase> producer;

    @TestConfiguration(proxyBeanMethods = false)
    static class ProducerConfig {
        @Bean
        MockProducer<String, SpecificRecordBase> producer() {
            return new MockProducer<>(false, new StringSerializer(), new AvroSerializer());
        }
    }

    @BeforeEach
    void clearProducer() {
        producer.clear();
    }

    static Stream<Arguments> validEvents() {
        return Stream.of(
                sensor("CLIMATE_SENSOR_EVENT", "\"temperatureC\":-6,\"humidity\":37,\"co2Level\":590",
                        new ClimateSensorAvro(-6, 37, 590)),
                sensor("LIGHT_SENSOR_EVENT", "\"linkQuality\":78,\"luminosity\":101", new LightSensorAvro(78, 101)),
                Arguments.of("LIGHT_SENSOR_EVENT with offset and zero readings", "/events/sensors", """
                        {"type":"LIGHT_SENSOR_EVENT","id":"123","hubId":"hub",
                         "timestamp":"2026-01-10T15:13:14.567+03:00","linkQuality":0,"luminosity":0}
                        """, "telemetry.sensors.v1",
                        new SensorEventAvro("123", "hub", TIMESTAMP, new LightSensorAvro(0, 0))),
                sensor("MOTION_SENSOR_EVENT", "\"linkQuality\":92,\"motion\":false,\"voltage\":3",
                        new MotionSensorAvro(92, false, 3)),
                sensor("SWITCH_SENSOR_EVENT", "\"state\":false", new SwitchSensorAvro(false)),
                sensor("TEMPERATURE_SENSOR_EVENT", "\"temperatureC\":0,\"temperatureF\":32",
                        new TemperatureSensorAvro(0, 32)),
                hub("DEVICE_ADDED", "\"id\":\"switch\",\"deviceType\":\"SWITCH_SENSOR\"",
                        new DeviceAddedEventAvro("switch", DeviceTypeAvro.SWITCH_SENSOR)),
                hub("DEVICE_REMOVED", "\"id\":\"switch\"", new DeviceRemovedEventAvro("switch")),
                hub("SCENARIO_REMOVED", "\"name\":\"abc\"", new ScenarioRemovedEventAvro("abc")),
                hub("SCENARIO_ADDED", """
                        "name":"evening",
                        "conditions":[
                          {"sensorId":"light","type":"LUMINOSITY","operation":"LOWER_THAN","value":35},
                          {"sensorId":"thermometer","type":"TEMPERATURE","operation":"EQUALS","value":1},
                          {"sensorId":"pir","type":"MOTION","operation":"EQUALS","value":1},
                          {"sensorId":"switch","type":"SWITCH","operation":"EQUALS","value":0},
                          {"sensorId":"pir","type":"MOTION","operation":"EQUALS"}
                        ],
                        "actions":[
                          {"sensorId":"lamp","type":"SET_VALUE","value":0},
                          {"sensorId":"switch","type":"DEACTIVATE"}
                        ]
                        """, new ScenarioAddedEventAvro("evening", List.of(
                        new ScenarioConditionAvro("light", ConditionTypeAvro.LUMINOSITY,
                                ConditionOperationAvro.LOWER_THAN, 35),
                        new ScenarioConditionAvro("thermometer", ConditionTypeAvro.TEMPERATURE,
                                ConditionOperationAvro.EQUALS, 1),
                        new ScenarioConditionAvro("pir", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, true),
                        new ScenarioConditionAvro("switch", ConditionTypeAvro.SWITCH,
                                ConditionOperationAvro.EQUALS, false),
                        new ScenarioConditionAvro("pir", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, null)
                ), List.of(new DeviceActionAvro("lamp", ActionTypeAvro.SET_VALUE, 0),
                        new DeviceActionAvro("switch", ActionTypeAvro.DEACTIVATE, null))))
        );
    }

    private static Arguments sensor(String type, String fields, SpecificRecordBase payload) {
        String json = """
                {"id":"device","hubId":"hub","timestamp":"%s","type":"%s",%s}
                """.formatted(TIMESTAMP, type, fields);
        return Arguments.of(type, "/events/sensors", json, "telemetry.sensors.v1",
                new SensorEventAvro("device", "hub", TIMESTAMP, payload));
    }

    private static Arguments hub(String type, String fields, SpecificRecordBase payload) {
        String json = """
                {"hubId":"hub","timestamp":"%s","type":"%s",%s}
                """.formatted(TIMESTAMP, type, fields);
        return Arguments.of(type, "/events/hubs", json, "telemetry.hubs.v1",
                new HubEventAvro("hub", TIMESTAMP, payload));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("validEvents")
    void publishesExpectedBinaryRecord(String type, String endpoint, String json, String topic,
                                      SpecificRecordBase expected) throws Exception {
        MvcResult pending = postEvent(endpoint, json);
        assertThat(producer.history()).hasSize(1);
        ProducerRecord<String, SpecificRecordBase> record = producer.history().getFirst();
        assertThat(record.topic()).isEqualTo(topic);
        assertThat(record.key()).isEqualTo("hub");
        assertThat(record.timestamp()).isEqualTo(TIMESTAMP.toEpochMilli());

        byte[] bytes = new AvroSerializer().serialize(topic, record.value());
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
        SpecificDatumReader<SpecificRecordBase> reader = new SpecificDatumReader<>(expected.getSchema());
        assertThat(reader.read(null, decoder)).isEqualTo(expected);
        assertThat(decoder.isEnd()).isTrue();

        assertThat(producer.completeNext()).isTrue();
        mvc.perform(asyncDispatch(pending)).andExpect(status().isOk());
    }

    @Test
    void defaultsTimestampAndOptionalLightReadings() throws Exception {
        Instant before = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        MvcResult pending = postEvent("/events/sensors", """
                {"type":"LIGHT_SENSOR_EVENT","hubId":"hub","id":"light"}
                """);

        SensorEventAvro event = (SensorEventAvro) producer.history().getFirst().value();
        assertThat(event.getTimestamp()).isBetween(before, Instant.now());
        assertThat(event.getPayload()).isEqualTo(new LightSensorAvro(0, 0));
        producer.completeNext();
        mvc.perform(asyncDispatch(pending)).andExpect(status().isOk());
    }

    @Test
    void waitsForAcknowledgementAndReportsBrokerFailure() throws Exception {
        MvcResult pending = postEvent("/events/sensors", SWITCH_EVENT);
        assertThatThrownBy(() -> pending.getAsyncResult(1)).isInstanceOf(IllegalStateException.class);
        assertThat(producer.errorNext(new TimeoutException("test broker timeout"))).isTrue();
        mvc.perform(asyncDispatch(pending)).andExpect(status().isServiceUnavailable());
    }

    static Stream<Arguments> invalidEvents() {
        return Stream.of(
                Arguments.of("/events/sensors", "{\"hubId\":\"hub\",\"id\":\"device\"}"),
                Arguments.of("/events/sensors", SWITCH_EVENT.replace("SWITCH_SENSOR_EVENT", "UNKNOWN")),
                Arguments.of("/events/hubs", SWITCH_EVENT),
                Arguments.of("/events/sensors", SWITCH_EVENT.replace("\"hub\"", "\" \"")),
                Arguments.of("/events/sensors", SWITCH_EVENT.replace("false", "null")),
                Arguments.of("/events/sensors", TIMED_SWITCH_EVENT.formatted("1700000000000")),
                Arguments.of("/events/sensors", TIMED_SWITCH_EVENT.formatted("null")),
                Arguments.of("/events/sensors", TIMED_SWITCH_EVENT.formatted("\"1700000000000\"")),
                Arguments.of("/events/sensors", TIMED_SWITCH_EVENT.formatted("\"\"")),
                Arguments.of("/events/sensors", TIMED_SWITCH_EVENT.formatted("\"2026-01-10T12:13:14\"")),
                Arguments.of("/events/sensors", SWITCH_EVENT + LIGHT_EVENT),
                Arguments.of("/events/sensors", LIGHT_EVENT.replace("59", "null")),
                Arguments.of("/events/sensors", LIGHT_EVENT.replace("75", "null")),
                Arguments.of("/events/sensors", SWITCH_EVENT.replace("\"device\"", "123")),
                Arguments.of("/events/sensors", SWITCH_EVENT.replace("\"hub\"", "true")),
                Arguments.of("/events/hubs", """
                        {"type":"DEVICE_REMOVED","hubId":"hub","id":1.5}
                        """),
                Arguments.of("/events/hubs", """
                        {"type":"DEVICE_ADDED","id":"d","hubId":"h","deviceType":"UNKNOWN"}
                        """),
                Arguments.of("/events/hubs", """
                        {"type":"SCENARIO_REMOVED","hubId":"h","name":"ab"}
                        """),
                Arguments.of("/events/hubs", """
                        {"type":"SCENARIO_ADDED","hubId":"h","name":"abc","conditions":[],"actions":[]}
                        """),
                Arguments.of("/events/hubs", """
                        {"type":"SCENARIO_ADDED","hubId":"h","name":"abc",
                         "conditions":[{"sensorId":"d","type":"MOTION"}],
                         "actions":[{"sensorId":"lamp","type":"ACTIVATE"}]}
                        """)
        );
    }

    @ParameterizedTest
    @MethodSource("invalidEvents")
    void rejectsInvalidRequestsBeforePublishing(String endpoint, String json) throws Exception {
        mvc.perform(post(endpoint).contentType(APPLICATION_JSON).content(json)).andExpect(status().isBadRequest());
        assertThat(producer.history()).isEmpty();
    }

    private MvcResult postEvent(String endpoint, String json) throws Exception {
        return mvc.perform(post(endpoint).contentType(APPLICATION_JSON).content(json))
                .andExpect(request().asyncStarted()).andReturn();
    }
}
