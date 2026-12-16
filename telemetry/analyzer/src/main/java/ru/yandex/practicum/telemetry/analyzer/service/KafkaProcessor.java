package ru.yandex.practicum.telemetry.analyzer.service;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@RequiredArgsConstructor
abstract class KafkaProcessor<T> {
    protected final Consumer<String, T> consumer;
    protected final String topic;
    protected final Duration pollTimeout;
    private final AtomicBoolean started = new AtomicBoolean();
    private final CountDownLatch stopping = new CountDownLatch(1);
    private final CountDownLatch closed = new CountDownLatch(1);

    abstract void process(ConsumerRecord<String, T> record);

    void onCommitted(TopicPartition partition) {
    }

    protected boolean begin() {
        return started.compareAndSet(false, true);
    }

    protected boolean isRunning() {
        return stopping.getCount() != 0 && !Thread.currentThread().isInterrupted();
    }

    protected void processBatch(ConsumerRecords<String, T> records) {
        boolean retry = false;
        for (TopicPartition partition : records.partitions()) {
            for (ConsumerRecord<String, T> record : records.records(partition)) {
                if (!isRunning()) {
                    return;
                }
                try {
                    process(record);
                    consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
                    onCommitted(partition);
                } catch (WakeupException e) {
                    throw e;
                } catch (RuntimeException e) {
                    // poll уже передвинул позицию за всю порцию. Остальные партиции можно обработать.
                    log.warn("Повторим обработку {} со смещения {}", partition, record.offset(), e);
                    consumer.seek(partition, record.offset());
                    retry = true;
                    break;
                }
            }
        }
        if (retry) {
            try {
                stopping.await(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public void stop() {
        if (stopping.getCount() != 0) {
            stopping.countDown();
            consumer.wakeup();
        }
    }

    protected void closeConsumer() {
        stopping.countDown();
        try {
            consumer.close(Duration.ofSeconds(5));
        } finally {
            closed.countDown();
        }
    }

    @PreDestroy
    void shutdown() {
        // При закрытии контекста до старта цикла консьюмер ещё не передан рабочему потоку.
        if (started.compareAndSet(false, true)) {
            closeConsumer();
            return;
        }
        stop();
        try {
            if (!closed.await(10, TimeUnit.SECONDS)) {
                log.warn("Истекло время ожидания закрытия консьюмера {}", topic);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
