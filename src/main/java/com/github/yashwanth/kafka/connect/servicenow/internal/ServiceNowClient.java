package com.github.yashwanth.kafka.connect.servicenow.internal;

import com.github.yashwanth.kafka.connect.servicenow.ServiceNowConfig;
import com.github.yashwanth.kafka.connect.servicenow.utils.AuthType;
import okhttp3.ConnectionPool;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.apache.kafka.connect.errors.ConnectException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.concurrent.TimeUnit;

public interface ServiceNowClient {

    JsonNode get(HttpUrl absoluteUrl);
    ZonedDateTime getCurrentTime(HttpUrl absoluteUrl);
    void close();

    JsonMapper sharedMapper = JsonMapper.shared();

    static ServiceNowClient getServiceNowClient(ServiceNowConfig config) {
        AuthType authType = AuthType.valueOf(
                config.getString(ServiceNowConfig.AUTH_TYPE_CONFIG)
        );

        OkHttpClient client = createHttpClient(config);

        return switch (authType) {
            case basic -> new ServiceNowBasicClient(config, client);
            case oauth2 -> new ServiceNowOauth2Client(config, client);
        };
    }

    static OkHttpClient createHttpClient(ServiceNowConfig config) {
        // TODO: need to add timeout and ssl configs
        return new OkHttpClient.Builder()
                .connectTimeout(10, TimeUnit.SECONDS)
                .readTimeout(30, TimeUnit.SECONDS)
                .writeTimeout(30, TimeUnit.SECONDS)
                // only one max idle connection is enough because we will be
                // making synchronous call from main thread only
                .connectionPool(new ConnectionPool(1, 5L, TimeUnit.MINUTES))
                .followRedirects(true)
                .followSslRedirects(true)
                .build();
    }

    static ZonedDateTime getCurrentTime(OkHttpClient client, HttpUrl absoluteUrl) {
        Request request = new Request.Builder()
                .url(absoluteUrl)
                .get()
                .build();
        try (Response response = client.newCall(request).execute()) {
            String rawDate = response.header("Date");
            if (rawDate == null) {
                throw new ConnectException("Date header missing in ServiceNow response");
            }
            return ZonedDateTime.parse(rawDate, DateTimeFormatter.RFC_1123_DATE_TIME);
        } catch (IOException | DateTimeParseException e) {
            throw new ConnectException("Error while fetching the current UTC date from servicenow", e);
        }
    }

    default String truncate(String s, int max) {
        return s.length() <= max ? s : s.substring(0, max) + "...";
    }
}
