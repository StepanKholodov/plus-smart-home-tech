package ru.yandex.practicum.telemetry.aggregator;

import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.AvroDeserializer;
import ru.yandex.practicum.kafka.telemetry.serialization.AvroSerializer;
import ru.yandex.practicum.kafka.telemetry.serialization.SensorEventDeserializer;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SnapshotStoreTest {
    private static final Instant START = Instant.ofEpochMilli(1000);
    private final SnapshotStore store = new SnapshotStore();

    @Test
    void keepsIndependentCopiesForEveryHub() {
        SensorsSnapshotAvro first = save("a", "s", START, new SwitchSensorAvro(true));
        SensorsSnapshotAvro second = save("a", "t", START.plusSeconds(1), new TemperatureSensorAvro(20, 68));
        SensorsSnapshotAvro other = save("b", "s", START, new SwitchSensorAvro(false));

        assertThat(first.getSensorsState()).containsOnlyKeys("s");
        assertThat(second.getSensorsState()).containsOnlyKeys("s", "t")
                .containsEntry("s", new SensorStateAvro(START, new SwitchSensorAvro(true)));
        assertThat(second.getTimestamp()).isEqualTo(START.plusSeconds(1));
        assertThat(other.getSensorsState()).containsOnlyKeys("s")
                .containsEntry("s", new SensorStateAvro(START, new SwitchSensorAvro(false)));
    }

    @Test
    void ignoresStaleDuplicateAndUnchangedMeasurements() {
        save("a", "s", START, new SwitchSensorAvro(true));
        assertThat(store.next(new SensorEventAvro("s", "a", START.minusMillis(1), new SwitchSensorAvro(false))))
                .isEmpty();
        assertThat(store.next(new SensorEventAvro("s", "a", START, new SwitchSensorAvro(true)))).isEmpty();
        assertThat(store.next(new SensorEventAvro("s", "a", START.plusMillis(1), new SwitchSensorAvro(true))))
                .isEmpty();
        Instant changed = START.plusMillis(2);
        assertThat(save("a", "s", changed, new SwitchSensorAvro(false)).getSensorsState())
                .containsEntry("s", new SensorStateAvro(changed, new SwitchSensorAvro(false)));
    }

    @Test
    void acceptsChangedReadingsWithTheSameMillisecondInKafkaOrder() {
        save("a", "s", START, new SwitchSensorAvro(true));
        SensorsSnapshotAvro changed = save("a", "s", START, new SwitchSensorAvro(false));
        assertThat(changed.getSensorsState()).containsEntry("s", new SensorStateAvro(START, new SwitchSensorAvro(false)));
    }

    @Test
    void tracksLatestDuplicateTimestampWithoutMutatingConfirmedSnapshot() {
        Instant t1 = Instant.ofEpochMilli(1);
        Instant t2 = Instant.ofEpochMilli(2);
        Instant t3 = Instant.ofEpochMilli(3);

        SensorsSnapshotAvro confirmed = save("hub", "s", t1, new SwitchSensorAvro(true));
        assertThat(store.next(new SensorEventAvro("s", "hub", t3, new SwitchSensorAvro(true)))).isEmpty();
        assertThat(confirmed.getSensorsState().get("s"))
                .isEqualTo(new SensorStateAvro(t1, new SwitchSensorAvro(true)));

        assertThat(store.next(new SensorEventAvro("s", "hub", t2, new SwitchSensorAvro(false)))).isEmpty();

        SensorsSnapshotAvro sameMaxTimeChange = save("hub", "s", t3, new SwitchSensorAvro(false));
        assertThat(sameMaxTimeChange.getSensorsState())
                .containsEntry("s", new SensorStateAvro(t3, new SwitchSensorAvro(false)));
        assertThat(confirmed.getSensorsState().get("s"))
                .isEqualTo(new SensorStateAvro(t1, new SwitchSensorAvro(true)));
    }

    @Test
    void observeAdvancesTimestampOnlyForMatchingSavedReading() {
        Instant t1 = Instant.ofEpochMilli(1);
        Instant t2 = Instant.ofEpochMilli(2);
        Instant t3 = Instant.ofEpochMilli(3);
        Instant t5 = Instant.ofEpochMilli(5);

        SensorsSnapshotAvro confirmed = save("hub", "s", t1, new SwitchSensorAvro(true));
        store.observe(new SensorEventAvro("s", "hub", t5, new SwitchSensorAvro(false)));
        store.observe(new SensorEventAvro("s", "hub", t3, new SwitchSensorAvro(true)));

        assertThat(confirmed.getSensorsState().get("s"))
                .isEqualTo(new SensorStateAvro(t1, new SwitchSensorAvro(true)));
        assertThat(store.next(new SensorEventAvro("s", "hub", t2, new SwitchSensorAvro(false)))).isEmpty();
        assertThat(store.next(new SensorEventAvro("s", "hub", t3, new SwitchSensorAvro(false)))).isPresent();
    }

    @Test
    void restoresAllReadingsFromAvroSnapshot() {
        SensorEventAvro event = new SensorEventAvro("s", "a", START, new SwitchSensorAvro(true));
        AvroSerializer serializer = new AvroSerializer();
        SensorEventAvro decoded = new SensorEventDeserializer().deserialize("input", serializer.serialize("input", event));
        SensorsSnapshotAvro snapshot = store.next(decoded).orElseThrow();

        AvroDeserializer<SensorsSnapshotAvro> reader = new AvroDeserializer<>(SensorsSnapshotAvro.class);
        store.save(reader.deserialize("output", serializer.serialize("output", snapshot)));
        assertThat(store.next(event)).isEmpty();
        assertThat(save("a", "t", START, new TemperatureSensorAvro(20, 68)).getSensorsState())
                .containsOnlyKeys("s", "t");
        assertThat(reader.deserialize("output", null)).isNull();
        assertThatThrownBy(() -> reader.deserialize("output", new byte[0]))
                .isInstanceOf(SerializationException.class);
    }

    private SensorsSnapshotAvro save(String hub, String sensor, Instant time, Object data) {
        SensorsSnapshotAvro snapshot = store.next(new SensorEventAvro(sensor, hub, time, data)).orElseThrow();
        store.save(snapshot);
        return snapshot;
    }
}
