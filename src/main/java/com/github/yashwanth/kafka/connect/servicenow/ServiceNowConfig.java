package com.github.yashwanth.kafka.connect.servicenow;

import com.github.yashwanth.kafka.connect.servicenow.utils.AuthType;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.errors.ConnectException;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.*;

public class ServiceNowConfig extends AbstractConfig {

    public static final String SERVICENOW_URL_CONFIG = "servicenow.url";
    private static final String SERVICENOW_URL_DOC = "ServiceNow instance url. For example: " +
            "https://mycompany.service-now.com/";
    private static final String SERVICENOW_URL_DISPLAY = "ServiceNow Instance URL";

    public static final String AUTH_TYPE_CONFIG = "auth.type";
    private static final String AUTH_TYPE_DOC = "Authentication mechanisms to authenticate with ServiceNow";
    private static final String AUTH_TYPE_DISPLAY = "ServiceNow authentication type";
    private static final String AUTH_TYPE_BASIC = "basic";
    private static final String AUTH_TYPE_OAUTH2 = "oauth2";
    private static final String AUTH_TYPE_UNSPECIFIED = "";

    public static final String BASIC_USER_CONFIG = "basic.user";
    private static final String BASIC_USER_DOC = "Basic auth user name";
    private static final String BASIC_USER_DISPLAY = "ServiceNow basic auth user name";

    public static final String BASIC_PASSWORD_CONFIG = "basic.password";
    private static final String BASIC_PASSWORD_DOC = "Basic auth user password";
    private static final String BASIC_PASSWORD_DISPLAY = "ServiceNow basic auth user password";

    public static final String OAUTH2_TOKEN_URL_CONFIG = "oauth2.token.url";
    private static final String OAUTH2_TOKEN_URL_DOC = "OAuth access token url. Default will be <servicenow.url>/oauth_token.do ";
    private static final String OAUTH2_TOKEN_URL_DISPLAY = "OAuth token url";

    public static final String OAUTH2_CLIENT_ID_CONFIG = "oauth2.client.id";
    private static final String OAUTH2_CLIENT_ID_DOC = "OAuth client id";
    private static final String OAUTH2_CLIENT_ID_DISPLAY = "OAuth client id";

    public static final String OAUTH2_CLIENT_SECRET_CONFIG = "oauth2.client.secret";
    private static final String OAUTH2_CLIENT_SECRET_DOC = "OAuth client secret";
    private static final String OAUTH2_CLIENT_SECRET_DISPLAY = "OAuth client secret";

protected static void addBaseConfig(final ConfigDef configDef) {
        final String baseGroupName = "baseGroup";
        int orderInBaseGroup = 0;
        configDef.define(
            SERVICENOW_URL_CONFIG,
            ConfigDef.Type.STRING,
            ConfigDef.NO_DEFAULT_VALUE,
            new ConfigDef.Validator() {
                @Override
                public void ensureValid(final String name, Object value) {
                    if(value == null) {
                        throw new ConfigException("servicenow.url must not be null");
                    }
                    final String trimmed = ((String) value).trim();
                    if(!trimmed.endsWith("/")) {
                        throw new ConfigException("servicenow.url must end with '/'");
                    }
                    final String errorMessage = "Not a valid http or https url";
                    try {
                        URI uri = new URI(trimmed);
                        if(!uri.isAbsolute()) {
                            throw new ConfigException(errorMessage);
                        }
                        if(!("http".equalsIgnoreCase(uri.getScheme()) ||
                                "https".equalsIgnoreCase(uri.getScheme()))) {
                            throw new ConfigException(errorMessage);
                        }
                    } catch (URISyntaxException e) {
                        throw new ConfigException(errorMessage);
                    }
                }
            },
            ConfigDef.Importance.HIGH,
            SERVICENOW_URL_DOC,
            baseGroupName,
            ++orderInBaseGroup,
            ConfigDef.Width.MEDIUM,
            SERVICENOW_URL_DISPLAY
        ).define(
            AUTH_TYPE_CONFIG,
            ConfigDef.Type.STRING,
            AUTH_TYPE_BASIC,
            ConfigDef.ValidString.in(
                    AUTH_TYPE_BASIC,
                    AUTH_TYPE_OAUTH2
            ),
            ConfigDef.Importance.MEDIUM,
            AUTH_TYPE_DOC,
            baseGroupName,
            ++orderInBaseGroup,
            ConfigDef.Width.SHORT,
            AUTH_TYPE_DISPLAY,
            Arrays.asList(
                BASIC_USER_CONFIG,
                BASIC_PASSWORD_CONFIG,
                OAUTH2_CLIENT_ID_CONFIG,
                OAUTH2_CLIENT_SECRET_CONFIG,
                OAUTH2_TOKEN_URL_CONFIG
            )
        ).define(
           BASIC_USER_CONFIG,
           ConfigDef.Type.STRING,
           "",
            ConfigDef.Importance.MEDIUM,
            BASIC_USER_DOC,
            baseGroupName,
            ++orderInBaseGroup,
            ConfigDef.Width.MEDIUM,
            BASIC_USER_DISPLAY,
            AUTH_DEPENDENTS_RECOMMENDER
        ).define(
            BASIC_PASSWORD_CONFIG,
            ConfigDef.Type.PASSWORD,
            "",
            ConfigDef.Importance.MEDIUM,
            BASIC_PASSWORD_DOC,
            baseGroupName,
            ++orderInBaseGroup,
            ConfigDef.Width.MEDIUM,
            BASIC_PASSWORD_DISPLAY,
            AUTH_DEPENDENTS_RECOMMENDER
        ).define(
            OAUTH2_CLIENT_ID_CONFIG,
            ConfigDef.Type.STRING,
            "",
            ConfigDef.Importance.MEDIUM,
            OAUTH2_CLIENT_ID_DOC,
            baseGroupName,
            ++orderInBaseGroup,
            ConfigDef.Width.MEDIUM,
            OAUTH2_CLIENT_ID_DISPLAY,
            AUTH_DEPENDENTS_RECOMMENDER
        ).define(
            OAUTH2_CLIENT_SECRET_CONFIG,
            ConfigDef.Type.PASSWORD,
            "",
            ConfigDef.Importance.MEDIUM,
            OAUTH2_CLIENT_SECRET_DOC,
            baseGroupName,
            ++orderInBaseGroup,
            ConfigDef.Width.MEDIUM,
            OAUTH2_CLIENT_SECRET_DISPLAY,
            AUTH_DEPENDENTS_RECOMMENDER
        ).define(
            OAUTH2_TOKEN_URL_CONFIG,
            ConfigDef.Type.STRING,
            "",
            new ConfigDef.NonNullValidator(),
            ConfigDef.Importance.MEDIUM,
            OAUTH2_TOKEN_URL_DOC,
            baseGroupName,
            ++orderInBaseGroup,
            ConfigDef.Width.MEDIUM,
            OAUTH2_TOKEN_URL_DISPLAY,
            AUTH_DEPENDENTS_RECOMMENDER
        );
    }

    private static final ConfigDef.Recommender AUTH_DEPENDENTS_RECOMMENDER = new AuthDependentsRecommender();

    private static class AuthDependentsRecommender implements ConfigDef.Recommender {

        @Override
        public List<Object> validValues(String keyName, Map<String, Object> config) {
            return Collections.emptyList();
        }

        @Override
        public boolean visible(String keyName, Map<String, Object> config) {
            String authType = (String) config.get(AUTH_TYPE_CONFIG);
            return isVisibleForAuthType(keyName, authType);
        }

        private boolean isVisibleForAuthType(final String keyName, final String authType) {
            switch(authType) {
                case AUTH_TYPE_BASIC:
                    return keyName.equals(BASIC_USER_CONFIG) ||
                            keyName.equals(BASIC_PASSWORD_CONFIG);
                case AUTH_TYPE_OAUTH2:
                    return keyName.equals(OAUTH2_CLIENT_ID_CONFIG) ||
                            keyName.equals(OAUTH2_CLIENT_SECRET_CONFIG) ||
                            keyName.equals(OAUTH2_TOKEN_URL_CONFIG);
                case AUTH_TYPE_UNSPECIFIED:
                    throw new ConfigException("Auth type must be specified");
                default:
                    throw new ConfigException("Invalid auth type: " + authType);
            }
        }
    }

    public static class NotBlankStringValidator implements ConfigDef.Validator {

        @Override
        public void ensureValid(String name, Object o) {
            if(ConfigDef.NO_DEFAULT_VALUE.equals(o)) return;
            String s = (String) o;
            if (s == null || s.trim().isEmpty()) {
                throw new ConfigException(name, o, "String must not be blank");
            }
        }

        @Override
        public String toString() {
            return "not-blank string";
        }
    }

    public ServiceNowConfig(ConfigDef definition, Map<?, ?> originals) {
        super(definition, originals);
    }

    public String getServicenowUrl() {
        return getString(SERVICENOW_URL_CONFIG);
    }

    public AuthType getAuthtype() {
        return AuthType.valueOf(getString(AUTH_TYPE_CONFIG));
    }

    public String getBasicUser() {
        if(getAuthtype() != AuthType.basic) {
            throw new IllegalStateException("getBasicUser method called when auth.type is " + getAuthtype().toString());
        }
        String username = getString(ServiceNowConfig.BASIC_USER_CONFIG);
        if(username == null || username.isEmpty()) {
            throw new ConnectException(ServiceNowConfig.BASIC_USER_CONFIG + " is empty for auth.type basic");
        }
        return username;
    }

    public String getBasicPassword() {
        if(getAuthtype() != AuthType.basic) {
            throw new IllegalStateException("getBasicPassword method called when auth.type is " + getAuthtype().toString());
        }
        Password passwordObj = getPassword(ServiceNowConfig.BASIC_PASSWORD_CONFIG);
        if(passwordObj == null || passwordObj.value().isEmpty()) {
            throw new ConnectException(ServiceNowConfig.BASIC_PASSWORD_CONFIG + " in empty for auth.type basic");
        }
        return passwordObj.value();
    }

    public String getOauth2ClientId() {
        if(getAuthtype() != AuthType.oauth2) {
            throw new IllegalStateException("getOauth2CliendId method called when auth.type is " + getAuthtype().toString());
        }
        String clientId = getString(OAUTH2_CLIENT_ID_CONFIG);
        if(clientId == null || clientId.isEmpty()) {
            throw new ConnectException(ServiceNowConfig.OAUTH2_CLIENT_ID_CONFIG + " is empty for auth.type oauth2");
        }
        return clientId;
    }

    public String getOauth2ClientSecret() {
        if (getAuthtype() != AuthType.oauth2) {
            throw new IllegalStateException("getOauth2ClientSecret method called when auth.type is " + getAuthtype().toString());
        }
        Password clientSecret = getPassword(OAUTH2_CLIENT_SECRET_CONFIG);
        if (clientSecret == null || clientSecret.value().isEmpty()) {
            throw new ConnectException(ServiceNowConfig.OAUTH2_CLIENT_SECRET_CONFIG + " is empty for auth.type oauth2");
        }
        return clientSecret.value();
    }
}
