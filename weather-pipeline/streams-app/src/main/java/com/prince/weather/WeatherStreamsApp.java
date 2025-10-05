package com.prince.weather;

import java.time.Instant;
import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonSyntaxException;

public class WeatherStreamsApp {
    private static final Gson gson = new Gson();

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "weather-streams-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "1000");

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> source = builder.stream("api-raw-data");

        KStream<String, String> processed = source
            .filter((k, v) -> v != null && !v.isBlank())
            .mapValues(v -> {
                try {
                    JsonObject root = JsonParser.parseString(v).getAsJsonObject();
                    JsonObject current = root.getAsJsonObject("current");
                    double temp = current.has("temperature_2m") ? current.get("temperature_2m").getAsDouble() : Double.NaN;
                    double rh = current.has("relative_humidity_2m") ? current.get("relative_humidity_2m").getAsDouble() : Double.NaN;

                    String status = Double.isNaN(temp) ? "unknown"
                            : (temp >= 35.0 ? "hot" : (temp <= 18.0 ? "cold" : "normal"));

                    JsonObject out = new JsonObject();
                    out.add("location", root.get("location"));
                    out.addProperty("temperature_c", temp);
                    out.addProperty("relative_humidity_pct", rh);
                    out.addProperty("status", status);
                    out.addProperty("fetched_at", root.get("fetched_at").getAsLong());
                    out.addProperty("processed_at", Instant.now().toEpochMilli());
                    out.addProperty("heat_risk", !Double.isNaN(temp) && !Double.isNaN(rh) && (temp >= 32.0 && rh >= 60.0));

                    return gson.toJson(out);
                } catch (JsonSyntaxException | IllegalStateException | NullPointerException e) {
                    return "{\"error\":\"parse_failed\"}";
                }
            });

        processed.to("api-processed-data");
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
}
