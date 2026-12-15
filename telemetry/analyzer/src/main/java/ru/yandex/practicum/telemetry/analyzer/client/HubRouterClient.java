package ru.yandex.practicum.telemetry.analyzer.client;

import com.google.protobuf.Timestamp;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioEvaluator.Command;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Component
public class HubRouterClient {
    @GrpcClient("hub-router")
    private HubRouterControllerBlockingStub router;

    public void send(Command command) {
        DeviceActionRequest request = toRequest(command, Instant.now());
        router.withDeadlineAfter(5, TimeUnit.SECONDS).handleDeviceAction(request);
    }

    DeviceActionRequest toRequest(Command command, Instant time) {
        Action action = command.action();
        DeviceActionProto.Builder payload = DeviceActionProto.newBuilder()
                .setSensorId(action.getSensorId())
                .setType(ActionTypeProto.valueOf(action.getType().name()));
        if (action.getValue() != null) {
            payload.setValue(action.getValue());
        }
        return DeviceActionRequest.newBuilder()
                .setHubId(command.hubId())
                .setScenarioName(command.scenarioName())
                .setAction(payload)
                .setTimestamp(Timestamp.newBuilder().setSeconds(time.getEpochSecond()).setNanos(time.getNano()))
                .build();
    }
}
