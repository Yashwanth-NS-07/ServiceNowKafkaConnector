package com.github.yashwanth.kafka.connect.servicenow;

import com.github.yashwanth.kafka.connect.servicenow.source.ServiceNowSourceConfig;
import com.github.yashwanth.kafka.connect.servicenow.source.ServiceNowSourceConfigValidator;
import com.github.yashwanth.kafka.connect.servicenow.source.ServiceNowSourceTask;
import com.github.yashwanth.kafka.connect.servicenow.utils.TableId;
import com.github.yashwanth.kafka.connect.servicenow.utils.Version;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.util.ConnectorUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class ServiceNowSourceConnector extends SourceConnector {
    private static final Logger log = LoggerFactory.getLogger(ServiceNowSourceConnector.class);

    private ServiceNowSourceConfig sourceConfig;
    private Map<String, String> configProps;

    @Override
    public void start(Map<String, String> props) {
        log.info("Starting ServiceNow source connector");
        try {
            configProps = props;
            sourceConfig = new ServiceNowSourceConfig(configProps);
        } catch(ConfigException e) {
            throw new ConfigException("Couldn't start ServiceNow source connector due to configuration error", e);
        }
    }

    @Override
    public Class<? extends Task> taskClass() {
        return ServiceNowSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        log.info("Configuring tasks");
        // We will not validate the servicenow.table.names config again,
        // it's already been validated by this.validate method
        List<TableId> tableIds = TableId.getTableIds(
                sourceConfig.getString(ServiceNowSourceConfig.SERVICENOW_TABLE_NAMES_CONFIG)
        );

        List<String> tableIdStringList = tableIds.stream()
                .map(id -> {
                    String tableName = id.getTableName();
                    String aliasName = id.getTableAlias();
                    if (aliasName == null || aliasName.isEmpty()) {
                        return tableName;
                    }
                    return tableName + ":" + aliasName;
                }).collect(Collectors.toList());

        if (tableIdStringList.isEmpty()) {
            log.warn("No table configured, returning no task configs");
            return Collections.emptyList();
        }

        int maxTasksFinal = Math.min(tableIdStringList.size(), maxTasks);
        List<List<String>> groupedTables = ConnectorUtils.groupPartitions(tableIdStringList, maxTasksFinal);

        List<Map<String, String>> taskConfigList = new ArrayList<>(groupedTables.size());
        for (List<String> tableList: groupedTables) {
            Map<String, String> taskConfig = new HashMap<>(configProps);
            String tables = String.join(",", tableList);

            taskConfig.put(
                    ServiceNowSourceConfig.SERVICENOW_TABLE_NAMES_CONFIG,
                    tables
            );
            taskConfigList.add(taskConfig);
        }
        log.info("Configured {} task(s) for {} table(s) (maxTasks={})",
                taskConfigList.size(), tableIdStringList.size(), maxTasks);

        return taskConfigList;
    }

    @Override
    public void stop() {
        log.info("Stopping ServiceNow source connector...");
    }

    @Override
    public Config validate(Map<String, String> connectorConfigs) {
        return ServiceNowSourceConfigValidator.validate(
            connectorConfigs
        );
    }

    /**
     * this method is called by validate method of super class
     */
    @Override
    public ConfigDef config() {
        return ServiceNowSourceConfig.CONFIG_DEF;
    }

    @Override
    public String version() {
        return Version.getVersion();
    }
}
