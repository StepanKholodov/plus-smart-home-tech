package ru.yandex.practicum.telemetry.collector.controller;

import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SwitchSensorProto;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.AvroSerializer;
import ru.yandex.practicum.telemetry.collector.config.KafkaSettings;
import ru.yandex.practicum.telemetry.collector.service.EventPublisher;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@ExtendWith(MockitoExtension.class)
class GrpcEventControllerTest {
    private final MockProducer<String, SpecificRecordBase> producer =
            new MockProducer<>(false, new StringSerializer(), new AvroSerializer());
    private final GrpcEventController controller = new GrpcEventController(
            new EventPublisher(producer, new KafkaSettings("localhost:9092", "sensors", "hubs")));
    private final SensorEventProto sensor = SensorEventProto.newBuilder().setId("switch").setHubId("home")
            .setTimestamp(Timestamp.newBuilder().setSeconds(20).setNanos(123_000_000))
            .setSwitchSensor(SwitchSensorProto.newBuilder().setState(false)).build();

    @Mock
    private StreamObserver<Empty> response;

    @Test
    void acknowledgesOnlyAfterBrokerConfirmsRecord() {
        controller.collectSensorEvent(sensor, response);
        verifyNoInteractions(response);
        assertThat(producer.history()).singleElement().satisfies(record -> {
            assertThat(record.topic()).isEqualTo("sensors");
            assertThat(record.key()).isEqualTo("home");
            assertThat(record.value()).isEqualTo(new SensorEventAvro("switch", "home",
                    Instant.ofEpochMilli(20_123), new SwitchSensorAvro(false)));
        });
        producer.completeNext();
        verify(response).onNext(Empty.getDefaultInstance());
        verify(response).onCompleted();
    }

    @Test
    void preservesFalseZeroAndAbsentValues() {
        HubEventProto request = HubEventProto.newBuilder().setHubId("home")
                .setScenarioAdded(ScenarioAddedEventProto.newBuilder().setName("lights")
                        .addCondition(ScenarioConditionProto.newBuilder().setSensorId("pir").setBoolValue(false))
                        .addAction(DeviceActionProto.newBuilder().setSensorId("bulb")
                                .setType(ActionTypeProto.SET_VALUE).setValue(0))
                        .addAction(DeviceActionProto.newBuilder().setSensorId("switch"))).build();
        controller.collectHubEvent(request, response);
        HubEventAvro event = (HubEventAvro) producer.history().getFirst().value();
        ScenarioAddedEventAvro scenario = (ScenarioAddedEventAvro) event.getPayload();
        assertThat(scenario.getConditions().getFirst().getValue()).isEqualTo(false);
        assertThat(scenario.getActions().getFirst().getValue()).isZero();
        assertThat(scenario.getActions().getLast().getValue()).isNull();
        producer.completeNext();
        verify(response).onCompleted();
    }

    @Test
    void rejectsMissingPayloadBeforeSending() {
        controller.collectSensorEvent(sensor.toBuilder().clearPayload().build(), response);
        assertThat(producer.history()).isEmpty();
        verifyError(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void reportsBrokerFailure() {
        controller.collectSensorEvent(sensor, response);
        producer.errorNext(new TimeoutException("broker timeout"));
        verifyError(Status.Code.UNAVAILABLE);
    }

    private void verifyError(Status.Code code) {
        verify(response).onError(argThat(error -> Status.fromThrowable(error).getCode() == code));
        verifyNoMoreInteractions(response);
    }
}
