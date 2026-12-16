package ru.yandex.practicum.telemetry.analyzer.service;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

import java.time.Duration;
import java.util.List;

@Service
public class HubEventProcessor extends KafkaProcessor<HubEventAvro> implements Runnable {
    private final HubEventService service;

    public HubEventProcessor(Consumer<String, HubEventAvro> consumer, HubEventService service,
                             @Value("${telemetry.topics.hubs}") String topic,
                             @Value("${telemetry.poll-timeout}") Duration pollTimeout) {
        super(consumer, topic, pollTimeout);
        this.service = service;
    }

    @Override
    public void run() {
        if (!begin()) {
            return;
        }
        try {
            consumer.subscribe(List.of(topic));
            while (isRunning()) {
                processBatch(consumer.poll(pollTimeout));
            }
        } catch (WakeupException e) {
            if (isRunning()) {
                throw e;
            }
        } finally {
            closeConsumer();
        }
    }

    @Override
    void process(ConsumerRecord<String, HubEventAvro> record) {
        if (record.value() != null) {
            service.process(record.value());
        }
    }
}
