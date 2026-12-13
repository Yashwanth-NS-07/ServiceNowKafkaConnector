package com.github.yashwanth.kafka.connect.servicenow.source;

import com.github.yashwanth.kafka.connect.servicenow.utils.DisplayValue;
import com.github.yashwanth.kafka.connect.servicenow.internal.ServiceNowClient;
import com.github.yashwanth.kafka.connect.servicenow.internal.ServiceNowOffset;
import com.github.yashwanth.kafka.connect.servicenow.internal.ServiceNowRecord;
import okhttp3.HttpUrl;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;

import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;

public class TableQuerier {
    private static final Logger log = LoggerFactory.getLogger(TableQuerier.class);
    private static final DateTimeFormatter SN_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            .withZone(ZoneOffset.UTC);

    private final String idColumn;
    private final String timestampColumn;
    private final long pollingIntervalMs;
    private final int batchSize;
    private final String topicName;
    private final DisplayValue displayValue;
    private final DisplayValue queryDisplayValue;
    private final boolean excludeReferenceLink;
    private final List<String> allowListFields;
    private final SchemaMapper schemaMapper;
    private final Map<String, String> partition;
    private final String tableName;
    private final String baseUrl;
    private final HttpUrl dummyUrl;

    private ServiceNowOffset offset;
    private long nextQueryAt = 0;
    private int retryAttempts = 0;

    // don't assign config and offsetReader to local variable, just let them vanish after initialization
    // I would have just passed all the arguments, but it will create mess here and when initializing
    public TableQuerier(
            ServiceNowSourceTableConfig config,
            OffsetStorageReader offsetReader,
            long nextQueryAt
    ) {
        this.idColumn = config.getIdField();
        this.timestampColumn = config.getTimestampField();
        this.pollingIntervalMs = config.getPollingIntervalMs();
        this.batchSize = config.getBatchSize();
        this.topicName = config.getTopicName();
        this.displayValue = config.getDisplayValue();
        this.queryDisplayValue = getQueryDisplayValue(displayValue);
        this.excludeReferenceLink = config.getExcludeReferenceLink();
        this.allowListFields = config.getAllowListFields();
        this.tableName = config.getTableName();
        this.schemaMapper = new SchemaMapper(
                displayValue,
                queryDisplayValue,
                excludeReferenceLink,
                config.getReferenceFields()
        );
        this.nextQueryAt = nextQueryAt;

        this.baseUrl = config.getServicenowUrl() + "api/now/table/" + tableName;
        this.partition = Collections.singletonMap("url", baseUrl);

        this.offset = ServiceNowOffset.fromOffset(
                offsetReader.offset(partition),
                baseUrl,
                config.getStartTimestamp()
        );

        this.dummyUrl = HttpUrl.parse(baseUrl +
                "?sysparm_query=sys_id=0&sysparm_limit=1&sysparm_no_count=true&sysparm_fields=sys_id"
        );
    }

    public List<SourceRecord> query(ServiceNowClient client) {
        HttpUrl queryUrl = getQueryUrl(client);
        JsonNode body = client.get(queryUrl);
        List<ServiceNowRecord> serviceNowRecordList = ServiceNowRecord.getServiceNowRecordList(
                body.path("result"),
                idColumn,
                timestampColumn
        );
        if(serviceNowRecordList.size() < batchSize) {
            log.debug("Records received from ServiceNow is less than bathc.size");
            updateNextQueryAt();
            if(serviceNowRecordList.isEmpty()) return Collections.emptyList();
        }

        // schema is same for all records in that request
        Schema schema = schemaMapper.getSchema(serviceNowRecordList.get(0));

        List<SourceRecord> sourceRecordList = new ArrayList<>();

        for (ServiceNowRecord snRecord: serviceNowRecordList) {
            Struct value = schemaMapper.getStruct(schema, snRecord);
            offset = snRecord.toOffset();
            sourceRecordList.add(new SourceRecord(
                    partition,
                    offset.toMap(),
                    topicName,
                    null,
                    null,
                    schema,
                    value
            ));
        }

        return sourceRecordList;
    }

    public String getTableName() { return this.tableName; }
    public long getNextQueryAt() { return this.nextQueryAt; }
    public void setNextQueryAt(long nextQueryAt) {
        this.nextQueryAt = nextQueryAt;
    }
    private void updateNextQueryAt() {
        this.nextQueryAt = System.currentTimeMillis() + pollingIntervalMs;
    }

    private HttpUrl getQueryUrl(ServiceNowClient client) {
        String lastTimestamp = offset.getTimestamp();
        String lastId = offset.getId();
        String toTimestamp = SN_FORMAT.format(
                client.getCurrentTime(dummyUrl).minusSeconds(1) // TODO: need to timestamp.delay.ms property
        );

        String query = timestampColumn + "=" + lastTimestamp
                + "^" + idColumn + ">" + lastId
                + "^NQ"
                + timestampColumn + ">" + lastTimestamp
                + "^" + timestampColumn + "<" + toTimestamp
                + "^ORDERBY" + timestampColumn
                + "^ORDERBY" + idColumn;

        log.debug("Query for next request: {}", query);

        HttpUrl.Builder builder = HttpUrl.get(baseUrl).newBuilder()
                .addQueryParameter("sysparm_query", query)
                .addQueryParameter("sysparm_limit", String.valueOf(batchSize))
                .addQueryParameter("sysparm_display_value", queryDisplayValue.toString().toLowerCase(Locale.ROOT))
                .addQueryParameter("sysparm_exclude_reference_link", String.valueOf(excludeReferenceLink))
                .addQueryParameter("sysparm_no_count", String.valueOf(true));

        if (!allowListFields.isEmpty()) {
            builder.addQueryParameter("sysparm_fields", String.join(",", allowListFields));
        }

        return builder.build();
    }

    private DisplayValue getQueryDisplayValue(DisplayValue value) {
        // Fetch both display and internal values, since offset handling relies on internal values
        // when value is not false
        return (value == DisplayValue.FALSE) ? DisplayValue.FALSE : DisplayValue.ALL;
    }

    public int recordFailure() {
        return ++retryAttempts;
    }
    public void resetFailures() {
        retryAttempts = 0;
    }
}
