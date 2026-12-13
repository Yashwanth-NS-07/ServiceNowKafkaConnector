package com.github.yashwanth.kafka.connect.servicenow.internal;

import org.apache.kafka.connect.errors.ConnectException;
import tools.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class ServiceNowRecord {

    private final JsonNode record;
    private final String id;
    private final String timestamp;

    private ServiceNowRecord(JsonNode record, String id, String timestamp) {
        this.record = record;
        this.id = id;
        this.timestamp = timestamp;
    }

    public JsonNode getRecord() { return this.record; }
    public String getId() { return this.id; }
    public String getTimestamp() { return this.timestamp; }

    public ServiceNowOffset toOffset() {
        return new ServiceNowOffset(timestamp, id);
    }

    public static List<ServiceNowRecord> getServiceNowRecordList(
            JsonNode arrayNode,
            String idColumnName,
            String timestampColumnName
    ) {
        Objects.requireNonNull(arrayNode, "arrayNode");
        Objects.requireNonNull(idColumnName, "idColumnName");
        Objects.requireNonNull(timestampColumnName, "timestampColumnName");

        if (!arrayNode.isArray()) {
            throw new IllegalArgumentException(
                    "Expected a JSON array but got " + arrayNode.getNodeType());
        }

        List<ServiceNowRecord> recordList = new ArrayList<>(arrayNode.size());

        int index = 0;
        for (JsonNode record : arrayNode) {
            String id = requiredText(record, idColumnName, index);
            String timestamp = requiredText(record, timestampColumnName, index);
            recordList.add(new ServiceNowRecord(record, id, timestamp));
            index++;
        }

        return recordList;
    }

    private static String requiredText(JsonNode record, String column, int index) {
        JsonNode node = record.path(column);

        // if display value is all, I am interested in value only, and we will fetch
        // both when user need only display value, because we will be handling everything
        // with internal values for id and timestamp
        if (node.isObject()) {
            node = node.path("value");
        }

        if (node.isMissingNode() || node.isNull()) {
            throw new ConnectException(
                    "Column '" + column + "' is missing or null in record at index " + index);
        }
        if (!node.isValueNode()) {
            throw new ConnectException(
                    "Column '" + column + "' has unsupported type " + node.getNodeType()
                            + " in record at index " + index);
        }

        String text = node.asText();
        if (text.isEmpty()) {
            throw new ConnectException(
                    "Column '" + column + "' is empty in record at index " + index);
        }
        return text;
    }
}
