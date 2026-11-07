package ru.nick.payments.common;

import tools.jackson.databind.json.JsonMapper;

/** Единая JSON-сериализация событий для всех сервисов. */
public final class EventJson {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private EventJson() {
    }

    public static String write(Object event) {
        return MAPPER.writeValueAsString(event);
    }

    public static <T> T read(String json, Class<T> type) {
        return MAPPER.readValue(json, type);
    }
}
