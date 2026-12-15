# Collector

Сервис спринта 19 принимает телеметрию по HTTP и сохраняет её в Kafka в бинарном формате Avro. Оба эндпоинта возвращают HTTP 200 после подтверждения брокера. Ключ сообщения равен `hubId`.

| POST | Типы событий | Топик |
| --- | --- | --- |
| `/events/sensors` | Климат, освещённость, движение, переключатель, температура | `telemetry.sensors.v1` |
| `/events/hubs` | Добавление и удаление устройства или сценария | `telemetry.hubs.v1` |

## Локальная проверка

Понадобятся JDK 21, Maven и Docker. Из корня проекта соберите Collector и запустите Kafka из шаблона курса.

```sh
mvn -pl telemetry/collector -am clean verify
docker compose up -d kafka kafka-init-topics
java -jar telemetry/collector/target/collector-1.0-SNAPSHOT.jar
```

Collector слушает порт 8080. Для проверки штатным Hub Router откройте второй терминал в корне проекта. Скрипт выбирает сценарий по имени текущей ветки `1-collector-json`.

```sh
cd hub-router
HUB_ROUTER_EXECUTION_COLLECTOR_PORT=8080 bash run-tests.sh
```

Пример запроса к запущенному сервису из OpenAPI. Если пропустить `timestamp`, Collector подставит текущее время. Для датчика температуры идентификаторы и время находятся в общей записи `SensorEventAvro`, как в схеме Hub Router.

```sh
curl -i http://localhost:8080/events/sensors \
  -H 'Content-Type: application/json' \
  -d '{"type":"LIGHT_SENSOR_EVENT","id":"sensor.light.3","hubId":"hub-2","linkQuality":75,"luminosity":59}'
```
