package ru.yandex.practicum.telemetry.collector.mapper;

import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.serializer.GeneralAvroSerializer;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.collector.model.ActionType;
import ru.yandex.practicum.telemetry.collector.model.ClimateSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.ConditionOperation;
import ru.yandex.practicum.telemetry.collector.model.ConditionType;
import ru.yandex.practicum.telemetry.collector.model.DeviceAction;
import ru.yandex.practicum.telemetry.collector.model.DeviceAddedEvent;
import ru.yandex.practicum.telemetry.collector.model.DeviceRemovedEvent;
import ru.yandex.practicum.telemetry.collector.model.DeviceType;
import ru.yandex.practicum.telemetry.collector.model.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.LightSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.MotionSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.ScenarioAddedEvent;
import ru.yandex.practicum.telemetry.collector.model.ScenarioCondition;
import ru.yandex.practicum.telemetry.collector.model.ScenarioRemovedEvent;
import ru.yandex.practicum.telemetry.collector.model.SensorEvent;
import ru.yandex.practicum.telemetry.collector.model.SwitchSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.TemperatureSensorEvent;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class EventMapperTest {

    private final EventMapper mapper = new EventMapper();
    private final Instant timestamp = Instant.parse("2024-08-06T15:11:24.157Z");

    @Test
    void mapsAllSensorPayloads() {
        ClimateSensorEvent climate = new ClimateSensorEvent();
        climate.setTemperatureC(21);
        climate.setHumidity(55);
        climate.setCo2Level(420);
        assertThat(mapper.toSensorEventAvro(fill(climate)).getPayload())
                .isInstanceOf(ClimateSensorAvro.class)
                .satisfies(p -> {
                    ClimateSensorAvro avro = (ClimateSensorAvro) p;
                    assertThat(avro.getTemperatureC()).isEqualTo(21);
                    assertThat(avro.getHumidity()).isEqualTo(55);
                    assertThat(avro.getCo2Level()).isEqualTo(420);
                });

        LightSensorEvent light = new LightSensorEvent();
        light.setLinkQuality(75);
        light.setLuminosity(59);
        assertThat(mapper.toSensorEventAvro(fill(light)).getPayload())
                .isEqualTo(LightSensorAvro.newBuilder().setLinkQuality(75).setLuminosity(59).build());

        MotionSensorEvent motion = new MotionSensorEvent();
        motion.setLinkQuality(90);
        motion.setMotion(true);
        motion.setVoltage(3100);
        assertThat(mapper.toSensorEventAvro(fill(motion)).getPayload())
                .isEqualTo(MotionSensorAvro.newBuilder().setLinkQuality(90).setMotion(true).setVoltage(3100).build());

        SwitchSensorEvent sw = new SwitchSensorEvent();
        sw.setState(true);
        assertThat(mapper.toSensorEventAvro(fill(sw)).getPayload())
                .isEqualTo(SwitchSensorAvro.newBuilder().setState(true).build());

        TemperatureSensorEvent temp = new TemperatureSensorEvent();
        temp.setTemperatureC(18);
        temp.setTemperatureF(64);
        SensorEventAvro tempAvro = mapper.toSensorEventAvro(fill(temp));
        assertThat(tempAvro.getPayload())
                .isEqualTo(TemperatureSensorAvro.newBuilder().setTemperatureC(18).setTemperatureF(64).build());
        assertThat(tempAvro.getId()).isEqualTo("sensor-1");
        assertThat(tempAvro.getHubId()).isEqualTo("hub-1");
        assertThat(tempAvro.getTimestamp()).isEqualTo(timestamp);
    }

    @Test
    void mapsAllHubPayloads() {
        DeviceAddedEvent added = fillHub(new DeviceAddedEvent());
        added.setId("sensor-10");
        added.setDeviceType(DeviceType.LIGHT_SENSOR);
        HubEventAvro addedAvro = mapper.toHubEventAvro(added);
        assertThat(addedAvro.getHubId()).isEqualTo("hub-1");
        assertThat(addedAvro.getTimestamp()).isEqualTo(timestamp);
        assertThat(addedAvro.getPayload())
                .isEqualTo(DeviceAddedEventAvro.newBuilder().setId("sensor-10").setType(DeviceTypeAvro.LIGHT_SENSOR).build());

        DeviceRemovedEvent removed = fillHub(new DeviceRemovedEvent());
        removed.setId("sensor-10");
        assertThat(mapper.toHubEventAvro(removed).getPayload())
                .isEqualTo(DeviceRemovedEventAvro.newBuilder().setId("sensor-10").build());

        ScenarioCondition condition = new ScenarioCondition();
        condition.setSensorId("sensor-10");
        condition.setType(ConditionType.LUMINOSITY);
        condition.setOperation(ConditionOperation.LOWER_THAN);
        condition.setValue(30);

        ScenarioCondition noValueCondition = new ScenarioCondition();
        noValueCondition.setSensorId("sensor-11");
        noValueCondition.setType(ConditionType.SWITCH);
        noValueCondition.setOperation(ConditionOperation.EQUALS);

        DeviceAction action = new DeviceAction();
        action.setSensorId("sensor-12");
        action.setType(ActionType.SET_VALUE);
        action.setValue(100);

        ScenarioAddedEvent scenario = fillHub(new ScenarioAddedEvent());
        scenario.setName("Evening light");
        scenario.setConditions(List.of(condition, noValueCondition));
        scenario.setActions(List.of(action));

        HubEventAvro scenarioAvro = mapper.toHubEventAvro(scenario);
        assertThat(scenarioAvro.getPayload()).isInstanceOf(ScenarioAddedEventAvro.class);
        ScenarioAddedEventAvro payload = (ScenarioAddedEventAvro) scenarioAvro.getPayload();
        assertThat(payload.getName()).isEqualTo("Evening light");
        assertThat(payload.getConditions()).hasSize(2);
        assertThat(payload.getConditions().get(0).getType()).isEqualTo(ConditionTypeAvro.LUMINOSITY);
        assertThat(payload.getConditions().get(0).getOperation()).isEqualTo(ConditionOperationAvro.LOWER_THAN);
        assertThat(payload.getConditions().get(0).getValue()).isEqualTo(30);
        assertThat(payload.getConditions().get(1).getValue()).isEqualTo(0);
        DeviceActionAvro mappedAction = payload.getActions().get(0);
        assertThat(mappedAction.getType()).isEqualTo(ActionTypeAvro.SET_VALUE);
        assertThat(mappedAction.getValue()).isEqualTo(100);

        ScenarioRemovedEvent scenarioRemoved = fillHub(new ScenarioRemovedEvent());
        scenarioRemoved.setName("Evening light");
        assertThat(mapper.toHubEventAvro(scenarioRemoved).getPayload())
                .isEqualTo(ScenarioRemovedEventAvro.newBuilder().setName("Evening light").build());
    }

    @Test
    void generalAvroSerializerProducesPlainAvroBinary() throws Exception {
        TemperatureSensorEvent event = new TemperatureSensorEvent();
        event.setTemperatureC(20);
        event.setTemperatureF(68);
        SensorEventAvro source = mapper.toSensorEventAvro(fill(event));

        byte[] bytes = new GeneralAvroSerializer().serialize("telemetry.sensors.v1", source);

        DatumReader<SensorEventAvro> reader = new SpecificDatumReader<>(SensorEventAvro.getClassSchema());
        SensorEventAvro decoded = reader.read(null, DecoderFactory.get().binaryDecoder(bytes, null));
        assertThat(decoded).isEqualTo(source);
    }

    private <T extends SensorEvent> T fill(T event) {
        event.setId("sensor-1");
        event.setHubId("hub-1");
        event.setTimestamp(timestamp);
        return event;
    }

    private <T extends HubEvent> T fillHub(T event) {
        event.setHubId("hub-1");
        event.setTimestamp(timestamp);
        return event;
    }
}
