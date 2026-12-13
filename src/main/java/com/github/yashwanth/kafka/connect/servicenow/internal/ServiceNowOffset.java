package com.github.yashwanth.kafka.connect.servicenow.internal;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

public class ServiceNowOffset {
    private static final Logger log = LoggerFactory.getLogger(ServiceNowOffset.class);
    private static final String TIMESTAMP_STRING = "timestamp";
    private static final String ID_STRING = "id";
    private static final String DEFAULT_ID = "0";
    // 'uuuu' is required instead of 'yyyy' when using ResolverStyle.STRICT
    private static final DateTimeFormatter TS_FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss")
            .withResolverStyle(ResolverStyle.STRICT);
    private static final Pattern SAFE_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");

    private final String timestamp;
    private final String id;

    protected ServiceNowOffset(String timestamp, String id) {
        this.timestamp = timestamp;
        this.id = id;
    }

    public String getTimestamp() { return this.timestamp; }
    public String getId() { return this.id; }

    public Map<String, String> toMap() {
        HashMap<String, String> map = new HashMap<>();
        map.put(TIMESTAMP_STRING, timestamp);
        map.put(ID_STRING, id);
        return map;
    }

    public static ServiceNowOffset fromOffset(
            Map<String, Object> offset,
            String partitionKey,
            String fallback
    ) {
        Objects.requireNonNull(partitionKey, "partitionKey");
        Objects.requireNonNull(fallback, "fallback");

        if (!isValidTimestamp(fallback)) {
            throw new IllegalArgumentException("start.timestamp '" + fallback
                    + "' must match format yyyy-MM-dd HH:mm:ss");
        }

        if (offset == null) {
            log.info("No offset stored for partition: {}, starting from start.timestamp: {}",
                    partitionKey, fallback);
            return new ServiceNowOffset(fallback, DEFAULT_ID);
        }

        String timestamp = getTimestampOffset(offset.get(TIMESTAMP_STRING), partitionKey);
        if (timestamp == null) {
            log.warn("Resetting offset for partition: {} to start.timestamp: {} and id: {}",
                    partitionKey, fallback, DEFAULT_ID);
            return new ServiceNowOffset(fallback, DEFAULT_ID);
        }

        String id = getIdOffset(offset.get(ID_STRING), partitionKey);
        return new ServiceNowOffset(timestamp, id);
    }
    private static String getTimestampOffset(
            Object raw,
            String partitionKey
    ) {
        if (!(raw instanceof String s)) {
            log.warn("Timestamp Offset for partition: {} has missing or non-string timestamp ({})",
                    partitionKey, raw);
            return null;
        }

        String timestamp = s.trim();
        if (timestamp.isEmpty() || !isValidTimestamp(timestamp)) {
            log.warn("Timestamp Offset for partition: {} has empty or invalid timestamp '{}'",
                    partitionKey, timestamp);
            return null;
        }

        log.info("Found timestamp offset: {} for partition: {}", timestamp, partitionKey);
        return timestamp;
    }
    private static String getIdOffset(
            Object raw,
            String partitionKey
    ) {
        if (!(raw instanceof String s)) {
            log.warn("Id Offset for partition: {} has missing or non-string id ({}), "
                    + "falling back to id: {}", partitionKey, raw, DEFAULT_ID);
            return DEFAULT_ID;
        }

        String id = s.trim();
        if (id.isEmpty() || !SAFE_ID.matcher(id).matches()) {
            log.warn("Id Offset for partition: {} has empty or invalid id '{}', "
                    + "falling back to id: {}", partitionKey, id, DEFAULT_ID);
            return DEFAULT_ID;
        }

        log.info("Found id offset: {} for partition: {}", id, partitionKey);
        return id;
    }

    public static boolean isValidTimestamp(String input) {
        try {
            LocalDateTime.parse(input, TS_FORMAT);
            return true;
        } catch (DateTimeParseException e) {
            return false;
        }
    }
}