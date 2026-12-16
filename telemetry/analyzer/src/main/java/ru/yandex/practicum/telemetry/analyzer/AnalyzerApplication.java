package ru.yandex.practicum.telemetry.analyzer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import ru.yandex.practicum.telemetry.analyzer.service.HubEventProcessor;
import ru.yandex.practicum.telemetry.analyzer.service.SnapshotProcessor;

@Slf4j
@SpringBootApplication
public class AnalyzerApplication {
    public static void main(String[] args) {
        try (ConfigurableApplicationContext context = SpringApplication.run(AnalyzerApplication.class, args)) {
            HubEventProcessor hubEventProcessor = context.getBean(HubEventProcessor.class);
            SnapshotProcessor snapshotProcessor = context.getBean(SnapshotProcessor.class);

            Thread hubEventsThread = new Thread(hubEventProcessor, "HubEventHandlerThread");
            hubEventsThread.setUncaughtExceptionHandler((thread, error) -> {
                log.error("Остановлен обработчик событий хаба", error);
                snapshotProcessor.stop();
            });
            hubEventsThread.start();
            snapshotProcessor.start();
        }
    }
}
