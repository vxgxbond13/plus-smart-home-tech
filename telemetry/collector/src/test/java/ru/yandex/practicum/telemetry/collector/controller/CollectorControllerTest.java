package ru.yandex.practicum.telemetry.collector.controller;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import ru.yandex.practicum.telemetry.collector.model.DeviceAddedEvent;
import ru.yandex.practicum.telemetry.collector.model.DeviceType;
import ru.yandex.practicum.telemetry.collector.model.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.LightSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.ScenarioAddedEvent;
import ru.yandex.practicum.telemetry.collector.model.SensorEvent;
import ru.yandex.practicum.telemetry.collector.service.CollectorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(CollectorController.class)
class CollectorControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private CollectorService collectorService;

    @Test
    void acceptsLightSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.light.3",
                  "hubId": "hub-2",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "linkQuality": 75,
                  "luminosity": 59,
                  "type": "LIGHT_SENSOR_EVENT"
                }
                """;

        mockMvc.perform(post("/events/sensors").contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().isOk());

        ArgumentCaptor<SensorEvent> captor = ArgumentCaptor.forClass(SensorEvent.class);
        verify(collectorService).collectSensorEvent(captor.capture());
        LightSensorEvent event = (LightSensorEvent) captor.getValue();
        assertThat(event.getId()).isEqualTo("sensor.light.3");
        assertThat(event.getHubId()).isEqualTo("hub-2");
        assertThat(event.getLinkQuality()).isEqualTo(75);
        assertThat(event.getLuminosity()).isEqualTo(59);
    }

    @Test
    void acceptsDeviceAddedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub-1",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "id": "sensor-5",
                  "deviceType": "MOTION_SENSOR",
                  "type": "DEVICE_ADDED"
                }
                """;

        mockMvc.perform(post("/events/hubs").contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().isOk());

        ArgumentCaptor<HubEvent> captor = ArgumentCaptor.forClass(HubEvent.class);
        verify(collectorService).collectHubEvent(captor.capture());
        DeviceAddedEvent event = (DeviceAddedEvent) captor.getValue();
        assertThat(event.getId()).isEqualTo("sensor-5");
        assertThat(event.getDeviceType()).isEqualTo(DeviceType.MOTION_SENSOR);
    }

    @Test
    void acceptsScenarioAddedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub-1",
                  "name": "Night mode",
                  "type": "SCENARIO_ADDED",
                  "conditions": [
                    {"sensorId": "sensor-1", "type": "LUMINOSITY", "operation": "LOWER_THAN", "value": 20}
                  ],
                  "actions": [
                    {"sensorId": "lamp-1", "type": "SET_VALUE", "value": 50}
                  ]
                }
                """;

        mockMvc.perform(post("/events/hubs").contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().isOk());

        ArgumentCaptor<HubEvent> captor = ArgumentCaptor.forClass(HubEvent.class);
        verify(collectorService).collectHubEvent(captor.capture());
        ScenarioAddedEvent event = (ScenarioAddedEvent) captor.getValue();
        assertThat(event.getName()).isEqualTo("Night mode");
        assertThat(event.getConditions()).hasSize(1);
        assertThat(event.getActions()).hasSize(1);
    }

    @Test
    void rejectsInvalidSensorEvent() throws Exception {
        String json = """
                {
                  "id": "",
                  "hubId": "hub-1",
                  "temperatureC": 20,
                  "temperatureF": 68,
                  "type": "TEMPERATURE_SENSOR_EVENT"
                }
                """;

        mockMvc.perform(post("/events/sensors").contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(collectorService);
    }

    @Test
    void rejectsUnknownEventType() throws Exception {
        String json = """
                {
                  "id": "sensor-1",
                  "hubId": "hub-1",
                  "type": "UNKNOWN_TYPE"
                }
                """;

        mockMvc.perform(post("/events/sensors").contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(collectorService);
    }
}
