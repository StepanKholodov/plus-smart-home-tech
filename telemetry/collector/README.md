# Collector

Collector принимает телеметрию по gRPC на порту 59091 и по HTTP на порту 8080.
Методы `CollectSensorEvent` и `CollectHubEvent` описаны в [контракте Protobuf](../serialization/proto-schemas/src/main/protobuf/telemetry/services/collector_controller.proto).
Оба интерфейса подтверждают запрос после записи события в Kafka в формате Avro с ключом `hubId`.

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

Для проверки gRPC штатным Hub Router откройте второй терминал в корне проекта.

```sh
cd hub-router
HUB_ROUTER_EXECUTION_COLLECTOR_PORT=59091 bash scripts/macos_linux/2-collector-grpc-tests.sh
```

Пример запроса к запущенному сервису из OpenAPI. Если пропустить `timestamp`, Collector подставит текущее время. Для датчика температуры идентификаторы и время находятся в общей записи `SensorEventAvro`, как в схеме Hub Router.

```sh
curl -i http://localhost:8080/events/sensors \
  -H 'Content-Type: application/json' \
  -d '{"type":"LIGHT_SENSOR_EVENT","id":"sensor.light.3","hubId":"hub-2","linkQuality":75,"luminosity":59}'
```
