package com.github.yashwanth.kafka.connect.servicenow.source;

import com.github.yashwanth.kafka.connect.servicenow.utils.TableId;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.ConfigKey;
import org.apache.kafka.common.config.ConfigValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

public class ServiceNowSourceConfigValidator {

    private static final Logger log = LoggerFactory.getLogger(ServiceNowSourceConfigValidator.class);

    public static Config validate(Map<String, String> configs) {
        Objects.requireNonNull(configs);
        ConfigDef combinedConfigDef = new ConfigDef(ServiceNowSourceConfig.CONFIG_DEF);

        Map<String, ConfigValue> baseConfigValidationResultMap = combinedConfigDef.validateAll(configs);
        List<ConfigValue> baseConfigValidationResultList = new ArrayList<>(baseConfigValidationResultMap.values());

        boolean baseConfigHasErrors = baseConfigValidationResultList.stream()
                .anyMatch(configValue -> !configValue.errorMessages().isEmpty());

        if(baseConfigHasErrors) {
            log.info("Validation failed");
            return new Config(baseConfigValidationResultList);
        }

        String tableNames = configs.get(ServiceNowSourceConfig.SERVICENOW_TABLE_NAMES_CONFIG);
        if(tableNames == null || tableNames.trim().isEmpty()) {
            ConfigValue configValue = baseConfigValidationResultMap.get(ServiceNowSourceConfig.SERVICENOW_TABLE_NAMES_CONFIG);
            configValue.addErrorMessage("No table names found in servicenow.table.names config");
            return new Config(baseConfigValidationResultList);
        }

        List<TableId> tableIdList = TableId.getTableIds(tableNames);

        // if tableIdList is of size 0, then no valid table names filled
        // in servicenow.table.names config. So we need to modify the config validation result
        // of servicenow.table.names config and return
        if(tableIdList.isEmpty()) {
            ConfigValue configValue = baseConfigValidationResultMap.get(ServiceNowSourceConfig.SERVICENOW_TABLE_NAMES_CONFIG);
            configValue.addErrorMessage("No table names found in servicenow.table.names config");
            return new Config(baseConfigValidationResultList);
        }

        // looking for duplicates names and alias in sevicenow.table.names
        List<String> duplicateNames = TableId.findDuplicateNames(tableIdList);
        if(!duplicateNames.isEmpty()) {
            ConfigValue configValue = baseConfigValidationResultMap.get(ServiceNowSourceConfig.SERVICENOW_TABLE_NAMES_CONFIG);
            configValue.addErrorMessage(
                    "Duplicate table name/alias identifiers found (must be unique): " + duplicateNames
            );
            return new Config(baseConfigValidationResultList);
        }

        // add all the table configs to base config
        for(TableId tableId: tableIdList) {
            ConfigDef tableConfigDef = ServiceNowSourceTableConfig.getTableConfigDef(tableId);
            Map<String, ConfigKey> tableConfigKeys = tableConfigDef.configKeys();

            for(Map.Entry<String, ConfigKey> tableConfigKey: tableConfigKeys.entrySet()) {
                combinedConfigDef.define(tableConfigKey.getValue());
            }
        }

        // again revalidate the configDef after adding all the table configDef's
        List<ConfigValue> finalValidationResults = combinedConfigDef.validate(configs);

        boolean configHasErrors = finalValidationResults.stream()
                .anyMatch(configValue -> !configValue.errorMessages().isEmpty());

        if(configHasErrors) {
            log.info("Validation failed");
        }
//        log.info(combinedConfigDef.toEnrichedRst());
        return new Config(finalValidationResults);
    }

}
