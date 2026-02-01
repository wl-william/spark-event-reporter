package com.example.reporter.client;

import com.example.reporter.model.ReportPayload;
import com.google.gson.Gson;
import org.apache.http.HttpEntity;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * 火山引擎事件上报HTTP客户端
 */
public class HttpReporter implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(HttpReporter.class);

    private final String baseUrl;
    private final String appKey;
    private final int connectTimeout;
    private final int socketTimeout;
    private final int maxRetries;

    private static final Gson gson = new Gson();

    public HttpReporter(String baseUrl, String appKey) {
        this(baseUrl, appKey, 5000, 10000, 3);
    }

    public HttpReporter(String baseUrl, String appKey, int connectTimeout, int socketTimeout, int maxRetries) {
        this.baseUrl = baseUrl;
        this.appKey = appKey;
        this.connectTimeout = connectTimeout;
        this.socketTimeout = socketTimeout;
        this.maxRetries = maxRetries;
    }

    /**
     * 使用 /v2/event/json 接口上报单条数据
     * @param payload 上报数据
     * @return 是否成功
     */
    public boolean reportEventJson(ReportPayload payload) {
        String url = baseUrl + "/v2/event/json";
        String jsonBody = gson.toJson(payload);
        return doPost(url, jsonBody);
    }

    /**
     * 使用 /v2/event/list 接口批量上报数据
     * @param payloads 批量上报数据列表
     * @return 是否成功
     */
    public boolean reportEventList(List<ReportPayload> payloads) {
        String url = baseUrl + "/v2/event/list";
        String jsonBody = gson.toJson(payloads);
        return doPost(url, jsonBody);
    }

    /**
     * 执行HTTP POST请求
     */
    private boolean doPost(String url, String jsonBody) {
        int retryCount = 0;
        while (retryCount < maxRetries) {
            try {
                boolean success = executePost(url, jsonBody);
                if (success) {
                    return true;
                }
                retryCount++;
                logger.warn("请求失败，准备第 {} 次重试, url: {}", retryCount, url);
                Thread.sleep(1000 * retryCount);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.error("重试等待被中断", e);
                return false;
            } catch (Exception e) {
                retryCount++;
                logger.error("请求异常，准备第 {} 次重试, url: {}, error: {}", retryCount, url, e.getMessage());
                try {
                    Thread.sleep(1000 * retryCount);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
        }
        logger.error("达到最大重试次数 {}, 上报失败, url: {}", maxRetries, url);
        return false;
    }

    /**
     * 执行单次POST请求
     */
    private boolean executePost(String url, String jsonBody) throws IOException {
        RequestConfig requestConfig = RequestConfig.custom()
                .setConnectTimeout(connectTimeout)
                .setSocketTimeout(socketTimeout)
                .setConnectionRequestTimeout(connectTimeout)
                .build();

        try (CloseableHttpClient httpClient = HttpClients.custom()
                .setDefaultRequestConfig(requestConfig)
                .build()) {

            HttpPost httpPost = new HttpPost(url);
            httpPost.setHeader("Content-Type", "application/json");
            httpPost.setHeader("X-MCS-AppKey", appKey);

            StringEntity entity = new StringEntity(jsonBody, StandardCharsets.UTF_8);
            httpPost.setEntity(entity);

            logger.debug("发送请求: url={}, body={}", url, jsonBody);

            try (CloseableHttpResponse response = httpClient.execute(httpPost)) {
                int statusCode = response.getStatusLine().getStatusCode();
                HttpEntity responseEntity = response.getEntity();
                String responseBody = responseEntity != null ?
                        EntityUtils.toString(responseEntity, StandardCharsets.UTF_8) : "";

                logger.debug("响应: statusCode={}, body={}", statusCode, responseBody);

                if (statusCode >= 200 && statusCode < 300) {
                    logger.info("上报成功: url={}", url);
                    return true;
                } else if (statusCode == 413) {
                    logger.error("请求体过大(413)，请减少单次上报的事件数量, url={}", url);
                    return false;
                } else {
                    logger.error("上报失败: statusCode={}, response={}", statusCode, responseBody);
                    return false;
                }
            }
        }
    }
}
