package io.sof.source;

import io.sof.trial.Json;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.IOException;

/** Checkpoint serializer that stores a value as JSON. */
public class JsonSerializer<T> implements SimpleVersionedSerializer<T> {
    private final Class<T> type;

    public JsonSerializer(Class<T> type) {
        this.type = type;
    }

    @Override
    public int getVersion() {
        return 1;
    }

    @Override
    public byte[] serialize(T value) throws IOException {
        return Json.MAPPER.writeValueAsBytes(value);
    }

    @Override
    public T deserialize(int version, byte[] serialized) throws IOException {
        return Json.MAPPER.readValue(serialized, type);
    }
}
