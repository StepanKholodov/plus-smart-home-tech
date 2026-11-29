package ru.yandex.practicum.telemetry.collector.model;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Getter;
import lombok.Setter;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(name = "CLIMATE_SENSOR_EVENT", value = SensorEvent.Climate.class),
        @JsonSubTypes.Type(name = "LIGHT_SENSOR_EVENT", value = SensorEvent.Light.class),
        @JsonSubTypes.Type(name = "MOTION_SENSOR_EVENT", value = SensorEvent.Motion.class),
        @JsonSubTypes.Type(name = "SWITCH_SENSOR_EVENT", value = SensorEvent.Switch.class),
        @JsonSubTypes.Type(name = "TEMPERATURE_SENSOR_EVENT", value = SensorEvent.Temperature.class)
})
@Getter
@Setter
public abstract sealed class SensorEvent extends TelemetryEvent {
    @NotBlank
    private String id;

    @Getter
    @Setter
    public static final class Climate extends SensorEvent {
        @NotNull
        private Integer temperatureC;
        @NotNull
        private Integer humidity;
        @NotNull
        private Integer co2Level;
    }

    @Getter
    @Setter
    public static final class Light extends SensorEvent {
        private int linkQuality;
        private int luminosity;
    }

    @Getter
    @Setter
    public static final class Motion extends SensorEvent {
        @NotNull
        private Integer linkQuality;
        @NotNull
        private Boolean motion;
        @NotNull
        private Integer voltage;
    }

    @Getter
    @Setter
    public static final class Switch extends SensorEvent {
        @NotNull
        private Boolean state;
    }

    @Getter
    @Setter
    public static final class Temperature extends SensorEvent {
        @NotNull
        private Integer temperatureC;
        @NotNull
        private Integer temperatureF;
    }
}
