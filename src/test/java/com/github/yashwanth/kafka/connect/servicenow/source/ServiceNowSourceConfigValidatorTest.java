package com.github.yashwanth.kafka.connect.servicenow.source;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
public class ServiceNowSourceConfigValidatorTest {

    private Map<String, String> map;

    @BeforeEach
    void baseConfig() {
        map = new HashMap<>();
        map.put("servicenow.url", "https://www.servicenow.com/");
        map.put("auth.type", "basic");
        map.put("basic.user", "user");
        map.put("basic.password", "password");
        map.put("servicenow.table.names", "  table:t , incident: i");
    }

    @Test
    void serviceNowUrlTest() {
        map.put("servicenow.url", null);
        Config config = ServiceNowSourceConfigValidator.validate(map);
        asserConfigError(config, "servicenow.url", "must not be null");

        map.put("servicenow.url", "https://www.servicenow.com");
        config = ServiceNowSourceConfigValidator.validate(map);
        asserConfigError(config, "servicenow.url", "must end with '/'");

        map.put("servicenow.url", "ftp://www.servicenow.com/");
        config = ServiceNowSourceConfigValidator.validate(map);
        asserConfigError(config, "servicenow.url", "Not a valid http or https url");

        map.put("servicenow.url", "https://www.servicenow.com/");
        map.put("servicenow.table.names", " ");
        config = ServiceNowSourceConfigValidator.validate(map);
        asserConfigError(config, "servicenow.table.names", "No table names found in servicenow.table.names config");

        map.put("servicenow.table.names", " , ");
        config = ServiceNowSourceConfigValidator.validate(map);
        asserConfigError(config, "servicenow.table.names", "No table names found in servicenow.table.names config");


        map.put("servicenow.table.names", null);
        config = ServiceNowSourceConfigValidator.validate(map);
        asserConfigError(config, "servicenow.table.names", "No table names found in servicenow.table.names config");
    }

    // -- helper methods

    private void asserConfigError(Config config, String configName, String expectedMessageFragment) {
        ConfigValue value = findConfigValue(config, configName);
        assertNotNull(value, "No ConfigValue found for " + configName);
        assertEquals(1, value.errorMessages().size());
        assertTrue(value.errorMessages().get(0).contains(expectedMessageFragment));
    }

    private ConfigValue findConfigValue(Config config, String name) {
        return config.configValues().stream()
                .filter(v -> v.name().equals(name))
                .findFirst()
                .orElse(null);
    }
}
