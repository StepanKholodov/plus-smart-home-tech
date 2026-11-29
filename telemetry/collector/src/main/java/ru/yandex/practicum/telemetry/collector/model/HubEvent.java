package ru.yandex.practicum.telemetry.collector.model;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import lombok.Getter;
import lombok.Setter;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;

import java.util.List;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(name = "DEVICE_ADDED", value = HubEvent.DeviceAdded.class),
        @JsonSubTypes.Type(name = "DEVICE_REMOVED", value = HubEvent.DeviceRemoved.class),
        @JsonSubTypes.Type(name = "SCENARIO_ADDED", value = HubEvent.ScenarioAdded.class),
        @JsonSubTypes.Type(name = "SCENARIO_REMOVED", value = HubEvent.ScenarioRemoved.class)
})
public abstract sealed class HubEvent extends TelemetryEvent {

    @Getter
    @Setter
    public static final class DeviceAdded extends HubEvent {
        @NotBlank
        private String id;
        @NotNull
        private DeviceTypeAvro deviceType;
    }

    @Getter
    @Setter
    public static final class DeviceRemoved extends HubEvent {
        @NotBlank
        private String id;
    }

    @Getter
    @Setter
    public static final class ScenarioAdded extends HubEvent {
        @NotBlank
        @Size(min = 3)
        private String name;
        @NotEmpty
        private List<@NotNull @Valid Condition> conditions;
        @NotEmpty
        private List<@NotNull @Valid Action> actions;
    }

    @Getter
    @Setter
    public static final class ScenarioRemoved extends HubEvent {
        @NotBlank
        @Size(min = 3)
        private String name;
    }

    public record Condition(@NotBlank String sensorId, @NotNull ConditionTypeAvro type,
                            @NotNull ConditionOperationAvro operation, Integer value) {
    }

    public record Action(@NotBlank String sensorId, @NotNull ActionTypeAvro type, Integer value) {
    }
}
