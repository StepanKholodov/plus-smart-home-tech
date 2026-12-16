package ru.yandex.practicum.telemetry.analyzer.config;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.Deserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.HubEventDeserializer;
import ru.yandex.practicum.kafka.telemetry.serialization.SensorsSnapshotDeserializer;

import java.util.Map;

@Configuration(proxyBeanMethods = false)
public class KafkaConfig {
    // Каждый consumer закрывает поток, выполняющий poll().
    @Bean(destroyMethod = "")
    Consumer<String, HubEventAvro> hubConsumer(KafkaProperties properties,
                                               @Value("${telemetry.groups.hubs}") String group) {
        return createConsumer(properties, group, HubEventDeserializer.class);
    }

    @Bean(destroyMethod = "")
    Consumer<String, SensorsSnapshotAvro> snapshotConsumer(KafkaProperties properties,
                                                          @Value("${telemetry.groups.snapshots}") String group) {
        return createConsumer(properties, group, SensorsSnapshotDeserializer.class);
    }

    private <T> Consumer<String, T> createConsumer(KafkaProperties properties, String group,
                                                   Class<? extends Deserializer<T>> deserializer) {
        Map<String, Object> config = properties.buildConsumerProperties(null);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, deserializer);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return new KafkaConsumer<>(config);
    }
}
