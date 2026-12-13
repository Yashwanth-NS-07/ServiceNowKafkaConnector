package com.github.yashwanth.kafka.connect.servicenow.source;

import com.github.yashwanth.kafka.connect.servicenow.internal.ServiceNowOffset;
import com.github.yashwanth.kafka.connect.servicenow.utils.DisplayValue;
import com.github.yashwanth.kafka.connect.servicenow.utils.TableId;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.stream.Collectors;

public class ServiceNowSourceTableConfig extends ServiceNowSourceConfig {
    public static final Logger log = LoggerFactory.getLogger(ServiceNowSourceTableConfig.class);

    private static final String INTERNAL_TABLE_NAME_CONFIG = "internal.table.name";

    public static final String TABLE = "table.";
    public static final String SYS_UPDATED_ON = "sys_updated_on";
    public static final String SYS_ID = "sys_id";

    public static final String TABLE_CONFIG_TOPIC_NAME_CONFIG = "topic";
    private static final String TABLE_CONFIG_TOPIC_NAME_DOC = "Topic name for which data need to be sent";
    private static final String TABLE_CONFIG_TOPIC_NAME_DISPLAY = "Topic name";

    public static final String TABLE_CONFIG_TIMESTAMP_FIELD_CONFIG = "timestamp.field";
    public static final String TABLE_CONFIG_TIMESTAMP_FIELD_DEFAULT = SYS_UPDATED_ON;
    private static final String TABLE_CONFIG_TIMESTAMP_FIELD_DOC = "Timestamp field to be used to fetch" +
            "the incremental data from ServiceNow table";
    private static final String TABLE_CONFIG_TIMESTAMP_FIELD_DISPLAY = "Timestamp field";

    public static final String TABLE_CONFIG_ID_FIELD_CONFIG = "id.field";
    public static final String TABLE_CONFIG_ID_FIELD_DEFAULT = SYS_ID;
    private static final String TABLE_CONFIG_ID_FIELD_DOC = "Primary key of the table, must be not null";
    private static final String TABLE_CONFIG_ID_FIELD_DISPLAY = "Id field";

    public static final String TABLE_CONFIG_DISPLAY_VALUE_CONFIG = "display.value";

    public static final String TABLE_CONFIG_ALLOWLIST_FIELDS_CONFIG = "allowlist.fields";
    private static final String TABLE_CONFIG_ALLOWLIST_FIELDS_DOC = "Specific list of columns to fetch, separate them by comma";
    private static final String TABLE_CONFIG_ALLOWLIST_FIELDS_DISPLAY = "Allowlist fields";

    public static final String TABLE_CONFIG_REFERENCE_FIELDS_CONFIG = "reference.fields";
    private static final String TABLE_CONFIG_REFERENCE_FIELDS_DOC = "List of reference columns to include link " +
            "when using exclude.reference.link as false, separate them by comma";
    private static final String TABLE_CONFIG_REFERENCE_FIELDS_DISPLAY = "Reference fields";

    private static final String TABLE_CONFIG_START_TIMESTAMP_DOC = "Time to start fetching data if no previous" +
            "offset found. By default it will refer from start.timestamp";

    private static final String TABLE_CONFIG_EXCLUDE_REFERENCE_LINK_DOC = "Whether to exclude the reference link of reference fields." +
            " By default will refer exclude.reference.link config.";

    private static final String TABLE_CONFIG_SERVICENOW_DISPLAY_VALUE_DOC = "Determines the type of data returned, " +
            "either the actual values from the database or the display values of the fields. " +
            "Valid values are true, false and all. " +
            "By default it will refer servicenow.display.value config";

    // below configs are taken from parent
    // 1. start.timestamp
    // 2. batch.size
    // 3. poll.interval.s
    // 4. exclude.reference.link

    private final String prefix;

    public ServiceNowSourceTableConfig(ConfigDef definition, Map<String, ?> props, TableId tableId) {
        super(definition, props);
        this.prefix = getConfigPrefix(tableId);
    }

    public static ConfigDef getTableConfigDef(TableId tableId) {
        Objects.requireNonNull(tableId);

        final String tableGroup = "tableGroup-" + tableId.getConfigName();
        int orderTableGroup = 0;


        final String prefix = getConfigPrefix(tableId);

        ConfigDef tableConfigDef = new ConfigDef();

        return tableConfigDef
        .defineInternal(
             prefix + INTERNAL_TABLE_NAME_CONFIG,
             ConfigDef.Type.STRING,
             tableId.getTableName(),
             ConfigDef.Importance.LOW
        )
        // if it's null or empty topic.prefix we will used table name is appended t it.
        .define(
            prefix + TABLE_CONFIG_TOPIC_NAME_CONFIG,
            ConfigDef.Type.STRING,
            null,
            new Validator() {
                @Override
                public void ensureValid(final String name, final Object value) {
                    if(value == null) return;

                    String trimmed = ((String) value).trim();
                    if(trimmed.isEmpty()) return;

                    if(INVALID_CHARS.matcher(trimmed).find()) {
                        throw new ConfigException(name, value,
                                "Topic name must not contain any character other than "
                                        + "ASCII alphanumerics, '.', '_' and '-'.");
                    }
                }
            },
            ConfigDef.Importance.LOW,
            TABLE_CONFIG_TOPIC_NAME_DOC,
            tableGroup,
            ++orderTableGroup,
            ConfigDef.Width.MEDIUM,
            TABLE_CONFIG_TOPIC_NAME_DISPLAY
        )
        .define(
        prefix + TABLE_CONFIG_TIMESTAMP_FIELD_CONFIG,
            ConfigDef.Type.STRING,
            TABLE_CONFIG_TIMESTAMP_FIELD_DEFAULT,
            new NotBlankStringValidator(),
            ConfigDef.Importance.LOW,
            TABLE_CONFIG_TIMESTAMP_FIELD_DOC,
            tableGroup,
            ++orderTableGroup,
            ConfigDef.Width.MEDIUM,
            TABLE_CONFIG_TIMESTAMP_FIELD_DISPLAY
        )
        .define(
            prefix + TABLE_CONFIG_ID_FIELD_CONFIG,
            ConfigDef.Type.STRING,
            TABLE_CONFIG_ID_FIELD_DEFAULT,
            new NotBlankStringValidator(),
            ConfigDef.Importance.LOW,
            TABLE_CONFIG_ID_FIELD_DOC,
            tableGroup,
            ++orderTableGroup,
            ConfigDef.Width.MEDIUM,
            TABLE_CONFIG_ID_FIELD_DISPLAY
        )
        // if it's null or empty, parent dispaly.value is used
        .define(
            prefix + TABLE_CONFIG_DISPLAY_VALUE_CONFIG,
            ConfigDef.Type.STRING,
            null,
            ConfigDef.ValidString.in(
                null, "",
                SERVICENOW_DISPLAY_VALUE_FALSE,
                SERVICENOW_DISPLAY_VALUE_TRUE,
                SERVICENOW_DISPLAY_VALUE_ALL
            ),
            ConfigDef.Importance.LOW,
            TABLE_CONFIG_SERVICENOW_DISPLAY_VALUE_DOC,
            tableGroup,
            ++orderTableGroup,
            ConfigDef.Width.SHORT,
            SERVICENOW_DISPLAY_VALUE_DISPLAY
        )
        // if the user is using this property, they need to fill timestamp.filed and
        // id.filed along with other fields, if not, all the fields will be picked
        .define(
            prefix + TABLE_CONFIG_ALLOWLIST_FIELDS_CONFIG,
            ConfigDef.Type.STRING,
            null,
            ConfigDef.Importance.LOW,
            TABLE_CONFIG_ALLOWLIST_FIELDS_DOC,
            tableGroup,
            ++orderTableGroup,
            ConfigDef.Width.LONG,
            TABLE_CONFIG_ALLOWLIST_FIELDS_DISPLAY
        )
        // if no offset found, and its null or empty, parent's is used
        .define(
            prefix + START_TIMESTAMP_CONFIG,
            ConfigDef.Type.STRING,
            null,
//            new TimestampValidator(),
            ConfigDef.Importance.LOW,
            TABLE_CONFIG_START_TIMESTAMP_DOC,
            tableGroup,
            ++orderTableGroup,
            ConfigDef.Width.MEDIUM,
            START_TIMESTAMP_DISPLAY
        ).define(
            prefix + BATCH_SIZE_CONFIG,
            ConfigDef.Type.INT,
            0, // if the values set here is greater than 0 then this will be considered, otherwise parents
            ConfigDef.Range.between(0, 10000),
            ConfigDef.Importance.HIGH,
            BATCH_SIZE_DOC + " By default it will refer batch.size config",
            tableGroup,
            ++orderTableGroup,
            ConfigDef.Width.SHORT,
            BATCH_SIZE_DISPLAY
        ).define(
            prefix + POLL_INTERVAL_S_CONFIG,
            ConfigDef.Type.LONG,
            1, // if the values set here is greater than 1 then this will be considered, otherwise parents
            ConfigDef.Range.between(1, 3600),
            ConfigDef.Importance.HIGH,
            POLL_INTERVAL_S_DOC + " By default it will refer poll.interval.s config",
            tableGroup,
            ++orderTableGroup,
            ConfigDef.Width.MEDIUM,
            POLL_INTERVAL_S_DISPLAY
        ).define(
            prefix + EXCLUDE_REFERENCE_LINK_CONFIG,
            ConfigDef.Type.STRING,
            null,
            ConfigDef.ValidString.in(
                null, "",
                EXCLUDE_REFERENCE_LINK_FALSE,
                EXCLUDE_REFERENCE_LINK_TRUE
            ),
            ConfigDef.Importance.LOW,
            TABLE_CONFIG_EXCLUDE_REFERENCE_LINK_DOC,
            tableGroup,
            ++orderTableGroup,
            ConfigDef.Width.SHORT,
            EXCLUDE_REFERENCE_LINK_DISPLAY
        ).define(
            prefix + TABLE_CONFIG_REFERENCE_FIELDS_CONFIG,
            ConfigDef.Type.STRING,
            null,
            ConfigDef.Importance.LOW,
            TABLE_CONFIG_REFERENCE_FIELDS_DOC,
            tableGroup,
            ++orderTableGroup,
            ConfigDef.Width.LONG,
            TABLE_CONFIG_REFERENCE_FIELDS_DISPLAY
        );
    }

    public String getTopicName() {
        String tableTopicName = getString(prefix + TABLE_CONFIG_TOPIC_NAME_CONFIG);
        if (tableTopicName != null && !tableTopicName.trim().isEmpty()) {
            return tableTopicName.trim();
        }
        String tableName = getTableName();
        return getString(TOPIC_PREFIX_CONFIG) + tableName;
    }

    public String getTimestampField() {
        return getString(prefix + TABLE_CONFIG_TIMESTAMP_FIELD_CONFIG);
    }

    public String getIdField() {
        return getString(prefix + TABLE_CONFIG_ID_FIELD_CONFIG);
    }

    public DisplayValue getDisplayValue() {
        String tableDisplayValue = getString(prefix + TABLE_CONFIG_DISPLAY_VALUE_CONFIG);
        if(tableDisplayValue != null && !tableDisplayValue.isEmpty()) {
            return DisplayValue.valueOf(tableDisplayValue.toUpperCase(Locale.ROOT));
        }
        return DisplayValue.valueOf(getString(SERVICENOW_DISPLAY_VALUE_CONFIG).toUpperCase(Locale.ROOT));
    }

    public String getStartTimestamp() {
        String tableStartTimestamp = getString(prefix + START_TIMESTAMP_CONFIG);
        if (tableStartTimestamp != null) {
            if(!ServiceNowOffset.isValidTimestamp(tableStartTimestamp)) {
                throw new IllegalArgumentException(prefix + START_TIMESTAMP_CONFIG +": " + tableStartTimestamp
                        + "' must match format yyyy-MM-dd HH:mm:ss");
            }
            return tableStartTimestamp;
        }
        String startTimestamp = getString(START_TIMESTAMP_CONFIG);
        if(startTimestamp == null || !ServiceNowOffset.isValidTimestamp(startTimestamp)) {
            throw new IllegalArgumentException(START_TIMESTAMP_CONFIG +": " + startTimestamp
                    + "' must match format yyyy-MM-dd HH:mm:ss");
        }
        return startTimestamp;
    }

    public long getPollingIntervalMs() {
        long tablePollingInterval = getLong(prefix + POLL_INTERVAL_S_CONFIG);
        if(tablePollingInterval > 1) {
            return tablePollingInterval * 1000;
        }
        return getLong(POLL_INTERVAL_S_CONFIG) * 1000;
    }

    public int getBatchSize() {
        int tableBatchSize = getInt(prefix + BATCH_SIZE_CONFIG);
        if (tableBatchSize > 0) {
            return tableBatchSize;
        }
        return getInt(BATCH_SIZE_CONFIG);
    }

    public boolean getExcludeReferenceLink() {
        String tableExcludeReferenceLink = getString(prefix + EXCLUDE_REFERENCE_LINK_CONFIG);
        if (tableExcludeReferenceLink != null && !tableExcludeReferenceLink.trim().isEmpty()) {
            return Boolean.parseBoolean(tableExcludeReferenceLink);
        }
        return Boolean.parseBoolean(getString(EXCLUDE_REFERENCE_LINK_CONFIG));
    }

    public List<String> getAllowListFields() {
        String raw = getString(prefix + TABLE_CONFIG_ALLOWLIST_FIELDS_CONFIG);
        if (raw == null || raw.trim().isEmpty()) {
            return Collections.emptyList(); // not configured: no filtering
        }
        Set<String> fields = Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(f -> !f.isEmpty())
                .collect(Collectors.toCollection(LinkedHashSet::new));

        for (String required : Arrays.asList(getIdField(), getTimestampField())) {
            if (!fields.contains(required)) {
                throw new ConfigException(
                        prefix + TABLE_CONFIG_ALLOWLIST_FIELDS_CONFIG, raw,
                        "Allow list must include the id field '" + getIdField()
                                + "' and timestamp field '" + getTimestampField() + "'");
            }
        }
        return new ArrayList<>(fields);
    }

    public List<String> getReferenceFields() {
        String raw = getString(prefix + TABLE_CONFIG_REFERENCE_FIELDS_CONFIG);
        if (raw == null || raw.trim().isEmpty()) {
            return Collections.emptyList(); // not configured: no filtering
        }
        return Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(f -> !f.isEmpty())
                .toList();
    }

    public String getTableName() {
        return getString(prefix + INTERNAL_TABLE_NAME_CONFIG);
    }

    private static String getConfigPrefix(TableId tableId) {
        return TABLE + tableId.getConfigName() + ".";
    }
}
