package ru.yandex.practicum.telemetry.collector.model;

import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.util.StdConverter;
import jakarta.validation.constraints.NotBlank;
import lombok.Getter;
import lombok.Setter;

import java.time.Instant;

@Getter
@Setter
public abstract class TelemetryEvent {
    @NotBlank
    private String hubId;

    @JsonSetter(nulls = Nulls.FAIL)
    @JsonDeserialize(converter = TimestampParser.class)
    private Instant timestamp = Instant.now();

    static final class TimestampParser extends StdConverter<String, Instant> {
        @Override
        public Instant convert(String value) {
            return Instant.parse(value);
        }
    }
}
