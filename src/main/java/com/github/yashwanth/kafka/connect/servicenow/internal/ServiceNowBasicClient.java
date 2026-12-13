package com.github.yashwanth.kafka.connect.servicenow.internal;

import com.github.yashwanth.kafka.connect.servicenow.ServiceNowConfig;
import okhttp3.Credentials;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.ResponseBody;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.time.ZonedDateTime;


public class ServiceNowBasicClient implements ServiceNowClient {
    private static final Logger log = LoggerFactory.getLogger(ServiceNowBasicClient.class);

    private final OkHttpClient httpClient;
    private final String basicCreds;

    protected ServiceNowBasicClient(ServiceNowConfig config, OkHttpClient client) {
        this.httpClient = client;
        this.basicCreds = Credentials.basic(config.getBasicUser(), config.getBasicPassword());
    }

    @Override
    public JsonNode get(HttpUrl absoluteUrl) {
        Request request = new Request.Builder()
                .url(absoluteUrl)
                .header("Authorization", basicCreds)
                .get()
                .build();

        try (Response response = httpClient.newCall(request).execute()) {
            ResponseBody responseBody = response.body();
            String body = responseBody != null ? responseBody.string() : "";

            if (!response.isSuccessful()) {
                String msg = "Error while fetching data from " + absoluteUrl
                        + ". Error code: " + response.code()
                        + ", response body: " + truncate(body, 500);

                if (response.code() >= 500 || response.code() == 429) {
                    throw new RetriableException(msg);
                }
                throw new ConnectException(msg);
            }

            if (body.isEmpty()) {
                throw new ConnectException("Empty response body from " + absoluteUrl);
            }

            MediaType contentType = responseBody.contentType();
            if (contentType == null || !"json".equalsIgnoreCase(contentType.subtype())) {
                throw new RetriableException(
                        "Response from " + absoluteUrl + " is not JSON, instance may be hibernating");
            }

            return sharedMapper.readTree(body);
        } catch (IOException ioe) {
            throw new RetriableException("I/O error while fetching data from " + absoluteUrl, ioe);
        }
    }

    @Override
    public ZonedDateTime getCurrentTime(HttpUrl absoluteUrl) {
        return ServiceNowClient.getCurrentTime(httpClient, absoluteUrl);
    }

    @Override
    public void close() {

    }
}