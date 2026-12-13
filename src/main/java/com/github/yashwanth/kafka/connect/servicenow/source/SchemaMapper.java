package com.github.yashwanth.kafka.connect.servicenow.source;

import com.github.yashwanth.kafka.connect.servicenow.internal.ServiceNowRecord;
import com.github.yashwanth.kafka.connect.servicenow.utils.DisplayValue;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class SchemaMapper {
    private static final Logger log = LoggerFactory.getLogger(SchemaMapper.class);
    private static final String VALUE = "value";
    private static final String DISPLAY_VALUE = "display_value";
    private static final String LINK = "link";
    private static final Schema STRING_SCHEMA = SchemaBuilder.string().optional().defaultValue("").build();

    private final DisplayValue displayValue;
    private final boolean excludeReferenceLink;
    private final Set<String> referenceFields;
    private final Map<List<String>, Schema> schemaCache = new HashMap<>();

    public SchemaMapper(
            DisplayValue displayValue,
            DisplayValue queryDisplayValue,
            boolean excludeReferenceLink,
            List<String> referenceFields
    ) {
        DisplayValue expectedQuery = displayValue == DisplayValue.FALSE ? DisplayValue.FALSE : DisplayValue.ALL;
        if(queryDisplayValue != expectedQuery) {
            throw new IllegalStateException("Expected query display value " + expectedQuery + " for display value " + displayValue + ", found: " + queryDisplayValue);
        }
        this.displayValue = displayValue;
        this.excludeReferenceLink = excludeReferenceLink;
        this.referenceFields = new HashSet<>(referenceFields);
    }

    public Schema getSchema(ServiceNowRecord record) {
        JsonNode jsonNode = record.getRecord();
        if(!jsonNode.isObject()) {
            throw new ConnectException("ServiceNow record is not a json object, found: " + jsonNode.getNodeType());
        }
        List<String> keys = new ArrayList<>();
        for (Map.Entry<String, JsonNode> entry : jsonNode.properties()) {
            keys.add(entry.getKey());
        }
        return schemaCache.computeIfAbsent(keys, this::buildRecordSchema);
    }

    private Schema buildRecordSchema(List<String> keys) {
        SchemaBuilder schemaBuilder = SchemaBuilder.struct().name("record");
        for (String key : keys) {
            buildSchema(schemaBuilder, key);
        }
        return schemaBuilder.build();
    }

    private boolean hasReferenceLink(String key) {
        return !excludeReferenceLink && referenceFields.contains(key);
    }

    private Schema structSchema(String name, String... fieldNames) {
        SchemaBuilder builder = SchemaBuilder.struct().name(name).optional();
        for (String fieldName : fieldNames) {
            builder.field(fieldName, STRING_SCHEMA);
        }
        return builder.build();
    }

    private void buildSchema(SchemaBuilder schemaBuilder, String key) {
        boolean hasLink = hasReferenceLink(key);
        if(displayValue == DisplayValue.FALSE) {
            schemaBuilder.field(key, hasLink ? structSchema(key, VALUE, LINK) : STRING_SCHEMA);
        } else if(displayValue == DisplayValue.TRUE) {
            schemaBuilder.field(key, hasLink ? structSchema(key, DISPLAY_VALUE, LINK) : STRING_SCHEMA);
        } else {
            // display value all
            schemaBuilder.field(key, hasLink ? structSchema(key, DISPLAY_VALUE, VALUE, LINK) : structSchema(key, DISPLAY_VALUE, VALUE));
        }
    }

    public Struct getStruct(Schema schema, ServiceNowRecord snRecord) {
        JsonNode jsonNode = snRecord.getRecord();
        if(!jsonNode.isObject()) {
            throw new ConnectException("ServiceNow record is not a json object, found: " + jsonNode.getNodeType());
        }
        Struct struct = new Struct(schema);
        for (Map.Entry<String, JsonNode> entry : jsonNode.properties()) {
            String key = entry.getKey();
            JsonNode value = entry.getValue();
            Field field = schema.field(key);
            if(field == null) {
                throw new DataException("Field '" + key + "' is not present in the schema");
            }
            if(value.isNull()) {
                continue;
            }
            struct.put(field, getValue(key, value, field.schema()));
        }
        return struct;
    }

    private String text(JsonNode node) {
        return node.asString("");
    }

    private String scalar(String key, JsonNode value) {
        if(value.isString()) {
            return value.asString();
        }
        throw new DataException("Field '" + key + "' expected a string but found " + value.getNodeType());
    }

    private Object getValue(String key, JsonNode value, Schema fieldSchema) {
        if(displayValue == DisplayValue.FALSE) {
            if(fieldSchema.type() == Schema.Type.STRING) {
                // plain field or reference with link excluded, tolerate an object if the field is missing in reference fields
                return value.isObject() ? text(value.path(VALUE)) : scalar(key, value);
            }
            Struct fieldStruct = new Struct(fieldSchema);
            if(value.isObject()) {
                fieldStruct.put(VALUE, text(value.path(VALUE)));
                fieldStruct.put(LINK, text(value.path(LINK)));
            } else {
                // empty reference comes as "" instead of an object
                fieldStruct.put(VALUE, scalar(key, value));
                fieldStruct.put(LINK, "");
            }
            return fieldStruct;
        }
        // display value TRUE or ALL, query is always ALL so value is always an object
        if(!value.isObject()) {
            throw new DataException("Field '" + key + "' expected an object but found " + value.getNodeType());
        }
        if(fieldSchema.type() == Schema.Type.STRING) {
            return text(value.path(DISPLAY_VALUE));
        }
        Struct fieldStruct = new Struct(fieldSchema);
        for (Field field : fieldSchema.fields()) {
            fieldStruct.put(field, text(value.path(field.name())));
        }
        return fieldStruct;
    }
}