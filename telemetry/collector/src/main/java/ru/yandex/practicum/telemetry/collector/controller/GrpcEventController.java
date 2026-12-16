package ru.yandex.practicum.telemetry.collector.controller;

import com.google.protobuf.Empty;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.server.service.GrpcService;
import org.apache.kafka.common.KafkaException;
import ru.yandex.practicum.grpc.telemetry.collector.CollectorControllerGrpc;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.telemetry.collector.service.EventPublisher;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

@Slf4j
@GrpcService
@RequiredArgsConstructor
public class GrpcEventController extends CollectorControllerGrpc.CollectorControllerImplBase {
    private final EventPublisher publisher;

    @Override
    public void collectSensorEvent(SensorEventProto request, StreamObserver<Empty> response) {
        collect(() -> publisher.publish(GrpcEventMapper.toAvro(request)), response);
    }

    @Override
    public void collectHubEvent(HubEventProto request, StreamObserver<Empty> response) {
        collect(() -> publisher.publish(GrpcEventMapper.toAvro(request)), response);
    }

    private void collect(Supplier<CompletableFuture<Void>> publish, StreamObserver<Empty> response) {
        try {
            publish.get().whenComplete((ignored, error) -> {
                if (error != null) {
                    unavailable(response, error);
                    return;
                }
                response.onNext(Empty.getDefaultInstance());
                response.onCompleted();
            });
        } catch (IllegalArgumentException e) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (KafkaException e) {
            unavailable(response, e);
        }
    }

    private void unavailable(StreamObserver<Empty> response, Throwable failure) {
        log.warn("Не удалось опубликовать событие в Kafka", failure);
        response.onError(Status.UNAVAILABLE.withDescription("Kafka не подтвердила запись события").asRuntimeException());
    }
}
