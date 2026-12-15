package ru.yandex.practicum.telemetry.collector.config;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verifyNoMoreInteractions;

class KafkaConfigTest {
    @ParameterizedTest(name = "flushFails = {0}")
    @ValueSource(booleans = {false, true})
    void flushesThenClosesProducerWithTimeoutOnContextShutdown(boolean flushFails) {
        try (MockedConstruction<?> producers = mockConstruction(KafkaProducer.class)) {
            Producer<?, ?> producer;
            try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
                TestPropertyValues.of(
                        "collector.kafka.bootstrap-servers=localhost:9092",
                        "collector.kafka.sensors-topic=telemetry.sensors.v1",
                        "collector.kafka.hubs-topic=telemetry.hubs.v1"
                ).applyTo(context);
                context.register(KafkaConfig.class);
                context.refresh();
                producer = context.getBean(Producer.class);
                assertThat(producers.constructed()).singleElement().isSameAs(producer);
                if (flushFails) {
                    doThrow(new KafkaException("flush failed")).when(producer).flush();
                }
            }

            InOrder calls = inOrder(producer);
            calls.verify(producer).flush();
            calls.verify(producer).close(Duration.ofSeconds(5));
            verifyNoMoreInteractions(producer);
        }
    }
}
