package ru.yandex.practicum.telemetry.analyzer.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioEvaluator.Command;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class HubRouterClientTest {
    private final HubRouterClient client = new HubRouterClient();

    @ParameterizedTest
    @EnumSource(ActionTypeAvro.class)
    void preservesCommandAndOptionalValue(ActionTypeAvro type) {
        Instant now = Instant.ofEpochSecond(1234, 567);
        Action action = new Action(1L, "lamp", type, null);
        DeviceActionRequest request = client.toRequest(new Command("hub", "light", action), now);

        assertThat(request.getHubId()).isEqualTo("hub");
        assertThat(request.getScenarioName()).isEqualTo("light");
        assertThat(request.getTimestamp().getSeconds()).isEqualTo(1234);
        assertThat(request.getTimestamp().getNanos()).isEqualTo(567);
        assertThat(request.getAction().getSensorId()).isEqualTo("lamp");
        assertThat(request.getAction().getType().name()).isEqualTo(type.name());
        assertThat(request.getAction().hasValue()).isFalse();
    }

    @Test
    void keepsExplicitZero() {
        Action action = new Action(1L, "lamp", ActionTypeAvro.SET_VALUE, 0);
        DeviceActionRequest request = client.toRequest(new Command("hub", "light", action), Instant.EPOCH);
        assertThat(request.getAction().hasValue()).isTrue();
        assertThat(request.getAction().getValue()).isZero();
    }
}
