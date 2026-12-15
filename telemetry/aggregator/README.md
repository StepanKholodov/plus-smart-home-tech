# Aggregator

Сервис читает `telemetry.sensors.v1` и публикует полный снимок изменившегося хаба в `telemetry.snapshots.v1`. Ключ сообщения совпадает с `hubId`. Более старые показания и повторы данных пропускаются. При совпадении времени разные показания применяются в порядке записей Kafka.

После назначения партиций Aggregator восстанавливает последние снимки хабов из доступной истории топика. Для полного восстановления Kafka должна хранить последний снимок каждого хаба. При большом объёме истории стоит включить компактизацию по ключу.

## Локальная проверка

Запустите Kafka и Collector по [инструкции](../collector/README.md). В отдельном терминале из корня проекта соберите и запустите Aggregator.

```sh
mvn -pl telemetry/aggregator -am clean verify
java -jar telemetry/aggregator/target/aggregator-1.0-SNAPSHOT.jar
```

В другом терминале из корня проекта выполните штатную проверку.

```sh
cd hub-router
HUB_ROUTER_EXECUTION_COLLECTOR_PORT=59091 bash scripts/macos_linux/3-aggregatorr-tests.sh
```
