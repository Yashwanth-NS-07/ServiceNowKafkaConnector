package com.github.yashwanth.kafka.connect.servicenow.internal;

import com.github.yashwanth.kafka.connect.servicenow.ServiceNowConfig;
import okhttp3.FormBody;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.time.ZonedDateTime;

public class ServiceNowOauth2Client implements ServiceNowClient {

    private static final Logger log = LoggerFactory.getLogger(ServiceNowOauth2Client.class);

    private final OkHttpClient httpClient;
    private final String oAuth2Url;
    private final String clientId;
    private final String clientSecret;
    private String accessToken;
    private long accessTokenExpiresAt;

    protected ServiceNowOauth2Client(ServiceNowConfig config, OkHttpClient client) {
        this.httpClient = client;
        this.oAuth2Url = getOAuth2Url(config);
        this.clientId = config.getOauth2ClientId();
        this.clientSecret = config.getOauth2ClientSecret();
    }

    @Override
    public JsonNode get(HttpUrl absoluteUrl) {
        Request request = new Request.Builder()
                .url(absoluteUrl)
                .header("Authorization", getAuthorizationHeaderValue())
                .get()
                .build();

        try (Response response = httpClient.newCall(request).execute()) {
            ResponseBody responseBody = response.body();
            String body = responseBody != null ? responseBody.string() : "";

            if (!response.isSuccessful()) {
                String msg = "Error while fetching data from " + absoluteUrl
                        + ". Error code: " + response.code()
                        + ", response body: " + truncate(body, 500);

                if (response.code() == 401) {
                    // token may have been revoked before expiry; force refresh on next poll
                    accessTokenExpiresAt = 0;
                    throw new RetriableException(msg);
                }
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

    private String getAuthorizationHeaderValue() {
        if(accessTokenExpiresAt <= System.currentTimeMillis()) {
            updateAccessTokenUsingClientSecret();
        }
        return "Bearer " + accessToken;
    }

    private void updateAccessTokenUsingClientSecret() {
        RequestBody requestBody = new FormBody.Builder()
                .add("grant_type", "client_credentials")
                .add("client_id", clientId)
                .add("client_secret", clientSecret)
                .build();

        Request request = new Request.Builder()
                .url(oAuth2Url)
                .post(requestBody)
                .build();

        try (Response response = httpClient.newCall(request).execute()) {
            ResponseBody responseBody = response.body();
            String body = responseBody != null ? responseBody.string() : "";

            if (!response.isSuccessful()) {
                String msg = "Error while fetching the access token. Error code: "
                        + response.code() + ", response body: " + body;
                if (response.code() >= 500 || response.code() == 429) {
                    throw new RetriableException(msg);
                }
                throw new ConnectException(msg);
            }

            if (body.isEmpty()) {
                throw new ConnectException("Response body is empty for access token response");
            }

            MediaType contentType = responseBody.contentType();
            if (contentType == null || !"json".equalsIgnoreCase(contentType.subtype())) {
                throw new RetriableException(
                        "Response content type is not application/json, instance may be hibernating");
            }

            JsonNode payload = sharedMapper.readTree(body);

            String token = payload.path("access_token").asText(null);
            if (token == null || token.isEmpty()) {
                throw new ConnectException("access_token missing in token response");
            }

            this.accessToken = token;
            // this.refreshToken = payload.path("refresh_token").asText(null); // may be absent
            long expiresIn = payload.path("expires_in").asLong(0);

            // absolute expiry time in epoch millis, with 1 minute buffer
            this.accessTokenExpiresAt = System.currentTimeMillis() + Math.max(expiresIn - 60, 0) * 1000;

        } catch (IOException ioe) {
            throw new ConnectException("Error while fetching the access token", ioe);
        }
    }

    private static String getOAuth2Url(ServiceNowConfig config) {
        String oAuth2Url = config.getString(ServiceNowConfig.OAUTH2_TOKEN_URL_CONFIG);
        String serviceNowUrl = config.getString(ServiceNowConfig.SERVICENOW_URL_CONFIG);

        String finalOauth2Url = (oAuth2Url != null && !oAuth2Url.isEmpty())
                ? oAuth2Url
                : serviceNowUrl + "oauth_token.do";

        log.info("ServiceNow oauth2 token endpoint '{}'", finalOauth2Url);
        return finalOauth2Url;
    }
}
