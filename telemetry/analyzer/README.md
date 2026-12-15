# Analyzer

Два обработчика Spring Kafka работают в отдельных группах.

| Топик | Группа | Обработка |
| --- | --- | --- |
| `telemetry.hubs.v1` | `analyzer-hubs` | Регистрация и удаление устройств и сценариев в PostgreSQL |
| `telemetry.snapshots.v1` | `analyzer-snapshots` | Проверка условий и отправка команд в Hub Router по gRPC |

Сценарий определяется хабом и названием. Повторная регистрация заменяет его условия и действия в одной транзакции. Все устройства должны принадлежать этому хабу. При удалении устройства удаляются зависимые сценарии целиком, чтобы оставшиеся условия не запускали действие ошибочно.

Каждое условие связано с конкретным датчиком. У одного датчика может быть несколько условий. Например, для проверки диапазона температуры можно задать верхнюю и нижнюю границы. Если отсутствует хотя бы одно показание, тип данных не подходит или значение условия не задано, сценарий не выполняется.

Для каждого подходящего сценария сервис отправляет все команды после завершения транзакции чтения. Смещение Kafka подтверждается после успешной обработки записи. При сбое между выполнением команды и подтверждением смещения возможна повторная доставка.

## Локальная проверка

Из корня проекта соберите сервисы с JDK 21 и запустите инфраструктуру из шаблона курса.

```sh
mvn -pl telemetry/collector,telemetry/aggregator,telemetry/analyzer -am clean verify
docker compose up -d kafka kafka-init-topics postgres
```

Дождитесь готовности Kafka и PostgreSQL. В отдельных терминалах из корня проекта запустите каждый сервис.

```sh
java -jar telemetry/collector/target/collector-1.0-SNAPSHOT.jar
```

```sh
java -jar telemetry/aggregator/target/aggregator-1.0-SNAPSHOT.jar
```

```sh
java -jar telemetry/analyzer/target/analyzer-1.0-SNAPSHOT.jar
```

Дождитесь назначения партиций обоим обработчикам Analyzer и Aggregator. Для сквозного теста используйте отдельное тестовое окружение с пустыми топиками и базой. Запустите Hub Router в четвёртом терминале.

```sh
cd hub-router
HUB_ROUTER_EXECUTION_COLLECTOR_PORT=59091 bash scripts/macos_linux/4-analyzer-tests.sh
```

По умолчанию Collector слушает gRPC на порту 59091, Hub Router принимает команды на 59090. Адреса и реквизиты подключения можно изменить через `KAFKA_BOOTSTRAP_SERVERS`, `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD` и `HUB_ROUTER_ADDRESS`. Сервис создаёт таблицы и триггеры по [схеме PostgreSQL](src/main/resources/schema.sql). Тесты жизненного цикла сценариев используют отдельную БД H2 в памяти.
