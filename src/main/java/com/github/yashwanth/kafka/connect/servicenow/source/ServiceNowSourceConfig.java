package com.github.yashwanth.kafka.connect.servicenow.source;

import com.github.yashwanth.kafka.connect.servicenow.ServiceNowConfig;
import com.github.yashwanth.kafka.connect.servicenow.internal.ServiceNowOffset;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigDef.ValidString;
import org.apache.kafka.common.config.ConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.regex.Pattern;

public class ServiceNowSourceConfig extends ServiceNowConfig {

    private static final Logger log = LoggerFactory.getLogger(ServiceNowSourceConfig.class);
    static final Pattern INVALID_CHARS = Pattern.compile("[^a-zA-Z0-9._-]");

    public static final String SERVICENOW_TABLE_NAMES_CONFIG = "servicenow.table.names";
    private static final String SERVICENOW_TABLE_NAMES_DOC = "Comma separated list of ServiceNow table names." +
            "For example: incidents, problems" +
            "And you can add the alias to those table names if they are too long. " +
            "For example: incidents:in, problems:prob" +
            "Next while overriding the individual table properties" +
            "tables properties must be provided with alias if used.";
    private static final String SERVICENOW_TABLE_NAMES_DISPLAY = "ServiceNow table names, comma separated";

    public static final String SERVICENOW_DISPLAY_VALUE_CONFIG = "servicenow.display.value";
    protected static final String SERVICENOW_DISPLAY_VALUE_DOC = "Determines the type of data returned, " +
            "either the actual values from the database or the display values of the fields. " +
            "Valid values are true, false and all. " +
            "This can be override by individual table properties";
    protected static final String SERVICENOW_DISPLAY_VALUE_DISPLAY = "ServiceNow display value";
    protected static final String SERVICENOW_DISPLAY_VALUE_FALSE = "false";
    protected static final String SERVICENOW_DISPLAY_VALUE_TRUE = "true";
    protected static final String SERVICENOW_DISPLAY_VALUE_ALL = "all";

    public static final String TOPIC_PREFIX_CONFIG = "topic.prefix";
    private static final String TOPIC_PREFIX_DOC = "Prefix to prepend to the ServiceNow table names" +
            " to generate Kafka topic name to publish the data.";
    private static final String TOPIC_PREFIX_DISPLAY = "Topic prefix";

    public static final String BATCH_SIZE_CONFIG = "batch.size";
    protected static final String BATCH_SIZE_DOC = "Size of the batch of records to be fetched from" +
            " ServiceNow.";
    protected static final String BATCH_SIZE_DISPLAY = "Batch size";
    protected static final int BATCH_SIZE_DEFAULT = 5000;

    public static final String START_TIMESTAMP_CONFIG = "start.timestmap";
    protected static final String START_TIMESTAMP_DOC = "Time to start fetching data if no previous" +
            "offsets found. Default is 1970-01-01 00:00:00 in UTC";
    protected static final String START_TIMESTAMP_DISPLAY = "Start timestamp config";
    protected static final String START_TIMESTAMP_DEFAULT = "1970-01-01 00:00:00";

    public static final String POLL_INTERVAL_S_CONFIG = "poll.interval.s";
    protected static final String POLL_INTERVAL_S_DOC = "Time in seconds to wait between consecutive requests.";
    protected static final String POLL_INTERVAL_S_DISPLAY = "Polling interval in seconds";
    protected static final int POLL_INTERVAL_S_DEFAULT = 20;

    public static final String EXCLUDE_REFERENCE_LINK_CONFIG = "exclude.reference.link";
    protected static final String EXCLUDE_REFERENCE_LINK_DOC = "Whether to exclude the reference link of " +
            "reference fields. By default it include all reference link";
    protected static final String EXCLUDE_REFERENCE_LINK_DISPLAY = "Exclude reference link";
    protected static final String EXCLUDE_REFERENCE_LINK_FALSE = "false";
    protected static final String EXCLUDE_REFERENCE_LINK_TRUE = "true";

    public static final ConfigDef CONFIG_DEF = defineConfigs();

    public ServiceNowSourceConfig(Map<String, ?> props) {
        super(CONFIG_DEF, props);
    }

    protected ServiceNowSourceConfig(ConfigDef subClassDefinition, Map<String, ?> props) {
        super(subClassDefinition, props);
    }

    private static ConfigDef defineConfigs() {
        ConfigDef configDef = new ConfigDef();
        addBaseConfig(configDef);
        addTableConfig(configDef);
        return configDef;
    }

    private static void addTableConfig(final ConfigDef configDef) {
        final String tableGroupName = "table";
        int tableGroupOrder = 0;
        configDef.define(
                TOPIC_PREFIX_CONFIG,
                ConfigDef.Type.STRING,
                "",
                new Validator() {
                    @Override
                    public void ensureValid(final String name, final Object value) {
                        if(value == null) {
                            throw new ConfigException(name, value, "Topic prefix must not be null.");
                        }

                        String trimmed = ((String) value).trim();
                        if(trimmed.length() > 249) {
                            throw new ConfigException(name, value,
                                    "Topic prefix length must not exceed max topic name length, 249 chars");
                        }
                        if(INVALID_CHARS.matcher(trimmed).find()) {
                            throw new ConfigException(name, value,
                                    "Topic prefix must not contain any character other than "
                                            + "ASCII alphanumerics, '.', '_' and '-'.");
                        }
                    }
                },
                ConfigDef.Importance.MEDIUM,
                TOPIC_PREFIX_DOC,
                tableGroupName,
                ++tableGroupOrder,
                ConfigDef.Width.MEDIUM,
                TOPIC_PREFIX_DISPLAY
        ).define(
            SERVICENOW_TABLE_NAMES_CONFIG,
            ConfigDef.Type.STRING,
            null,
            ConfigDef.Importance.HIGH,
            SERVICENOW_TABLE_NAMES_DOC,
            tableGroupName,
            ++tableGroupOrder,
            ConfigDef.Width.LONG,
            SERVICENOW_TABLE_NAMES_DISPLAY
        ).define(
            SERVICENOW_DISPLAY_VALUE_CONFIG,
            ConfigDef.Type.STRING,
            SERVICENOW_DISPLAY_VALUE_FALSE,
            ValidString.in(
                SERVICENOW_DISPLAY_VALUE_FALSE,
                SERVICENOW_DISPLAY_VALUE_TRUE,
                SERVICENOW_DISPLAY_VALUE_ALL
            ),
            ConfigDef.Importance.HIGH,
            SERVICENOW_DISPLAY_VALUE_DOC,
            tableGroupName,
            ++tableGroupOrder,
            ConfigDef.Width.SHORT,
            SERVICENOW_DISPLAY_VALUE_DISPLAY
        ).define(
            BATCH_SIZE_CONFIG,
            ConfigDef.Type.INT,
            BATCH_SIZE_DEFAULT,
            ConfigDef.Range.between(1, 10000),
            ConfigDef.Importance.HIGH,
            BATCH_SIZE_DOC,
            tableGroupName,
            ++tableGroupOrder,
            ConfigDef.Width.SHORT,
            BATCH_SIZE_DISPLAY
        ).define(
            START_TIMESTAMP_CONFIG,
            ConfigDef.Type.STRING,
            START_TIMESTAMP_DEFAULT,
            new TimestampValidator(),
            ConfigDef.Importance.LOW,
            START_TIMESTAMP_DOC,
            tableGroupName,
            ++tableGroupOrder,
            ConfigDef.Width.MEDIUM,
            START_TIMESTAMP_DISPLAY
        ).define(
            POLL_INTERVAL_S_CONFIG,
            ConfigDef.Type.LONG,
            POLL_INTERVAL_S_DEFAULT,
            ConfigDef.Range.between(2, 3600),
            ConfigDef.Importance.HIGH,
            POLL_INTERVAL_S_DOC,
            tableGroupName,
            ++tableGroupOrder,
            ConfigDef.Width.MEDIUM,
            POLL_INTERVAL_S_DISPLAY
        ).define(
            EXCLUDE_REFERENCE_LINK_CONFIG,
            ConfigDef.Type.STRING,
            EXCLUDE_REFERENCE_LINK_FALSE,
            ValidString.in(
                EXCLUDE_REFERENCE_LINK_FALSE,
                EXCLUDE_REFERENCE_LINK_TRUE
            ),
            ConfigDef.Importance.LOW,
            EXCLUDE_REFERENCE_LINK_DOC,
            tableGroupName,
            ++tableGroupOrder,
            ConfigDef.Width.SHORT,
            EXCLUDE_REFERENCE_LINK_DISPLAY
        );
    }

    public static class TimestampValidator implements ConfigDef.Validator {

        @Override
        public void ensureValid(String name, Object o) {
            String s = (String) o;
            if (s == null || s.trim().isEmpty() || !ServiceNowOffset.isValidTimestamp(s)) {
                throw new ConfigException(name, s, "Not a valid timestamp");
            }
        }

        @Override
        public String toString() {
            return "timestamp format validator";
        }
    }
    public static void main(String[] a) {
        System.out.println(CONFIG_DEF.toEnrichedRst());
    }
}
