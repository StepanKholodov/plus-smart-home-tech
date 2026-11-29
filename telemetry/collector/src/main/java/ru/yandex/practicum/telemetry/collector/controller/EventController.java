package ru.yandex.practicum.telemetry.collector.controller;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.KafkaException;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.yandex.practicum.telemetry.collector.model.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.SensorEvent;
import ru.yandex.practicum.telemetry.collector.service.EventPublisher;

import java.util.concurrent.CompletableFuture;

@Slf4j
@RestController
@RequestMapping("/events")
@RequiredArgsConstructor
public class EventController {
    private final EventPublisher publisher;

    @PostMapping(path = "/sensors", consumes = MediaType.APPLICATION_JSON_VALUE)
    public CompletableFuture<Void> collectSensorEvent(@Valid @RequestBody SensorEvent event) {
        return publisher.publish(event);
    }

    @PostMapping(path = "/hubs", consumes = MediaType.APPLICATION_JSON_VALUE)
    public CompletableFuture<Void> collectHubEvent(@Valid @RequestBody HubEvent event) {
        return publisher.publish(event);
    }

    @ExceptionHandler(KafkaException.class)
    public ProblemDetail handleKafkaFailure(KafkaException exception) {
        log.warn("Не удалось опубликовать событие в Kafka", exception);
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                "Не удалось подтвердить запись события в Kafka");
    }
}
