package com.example.reporter.config;

import java.io.Serializable;

/**
 * 事件上报配置类
 */
public class ReporterConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    // 火山引擎API基础URL
    private String apiBaseUrl;

    // 应用AppKey
    private String appKey;

    // Hive表名
    private String hiveTable;

    // 分区日期
    private String partitionDate;

    // 批次大小（单次上报事件数，建议不超过20）
    private int batchSize = 20;

    // 上报模式: "json" 使用/v2/event/json, "list" 使用/v2/event/list
    private String reportMode = "list";

    // 连接超时时间（毫秒）
    private int connectTimeout = 5000;

    // 读取超时时间（毫秒）
    private int socketTimeout = 10000;

    // 最大重试次数
    private int maxRetries = 3;

    // 是否启用干运行模式（不实际发送请求）
    private boolean dryRun = false;

    public ReporterConfig() {
    }

    public String getApiBaseUrl() {
        return apiBaseUrl;
    }

    public void setApiBaseUrl(String apiBaseUrl) {
        this.apiBaseUrl = apiBaseUrl;
    }

    public String getAppKey() {
        return appKey;
    }

    public void setAppKey(String appKey) {
        this.appKey = appKey;
    }

    public String getHiveTable() {
        return hiveTable;
    }

    public void setHiveTable(String hiveTable) {
        this.hiveTable = hiveTable;
    }

    public String getPartitionDate() {
        return partitionDate;
    }

    public void setPartitionDate(String partitionDate) {
        this.partitionDate = partitionDate;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    public String getReportMode() {
        return reportMode;
    }

    public void setReportMode(String reportMode) {
        this.reportMode = reportMode;
    }

    public int getConnectTimeout() {
        return connectTimeout;
    }

    public void setConnectTimeout(int connectTimeout) {
        this.connectTimeout = connectTimeout;
    }

    public int getSocketTimeout() {
        return socketTimeout;
    }

    public void setSocketTimeout(int socketTimeout) {
        this.socketTimeout = socketTimeout;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }

    public boolean isDryRun() {
        return dryRun;
    }

    public void setDryRun(boolean dryRun) {
        this.dryRun = dryRun;
    }

    /**
     * 从命令行参数构建配置
     */
    public static ReporterConfig fromArgs(String[] args) {
        ReporterConfig config = new ReporterConfig();

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--api-url":
                    config.setApiBaseUrl(args[++i]);
                    break;
                case "--app-key":
                    config.setAppKey(args[++i]);
                    break;
                case "--hive-table":
                    config.setHiveTable(args[++i]);
                    break;
                case "--partition-date":
                    config.setPartitionDate(args[++i]);
                    break;
                case "--batch-size":
                    config.setBatchSize(Integer.parseInt(args[++i]));
                    break;
                case "--report-mode":
                    config.setReportMode(args[++i]);
                    break;
                case "--connect-timeout":
                    config.setConnectTimeout(Integer.parseInt(args[++i]));
                    break;
                case "--socket-timeout":
                    config.setSocketTimeout(Integer.parseInt(args[++i]));
                    break;
                case "--max-retries":
                    config.setMaxRetries(Integer.parseInt(args[++i]));
                    break;
                case "--dry-run":
                    config.setDryRun(true);
                    break;
                default:
                    break;
            }
        }

        return config;
    }

    /**
     * 验证配置有效性
     */
    public void validate() {
        if (apiBaseUrl == null || apiBaseUrl.isEmpty()) {
            throw new IllegalArgumentException("API URL不能为空，请使用 --api-url 参数指定");
        }
        if (appKey == null || appKey.isEmpty()) {
            throw new IllegalArgumentException("AppKey不能为空，请使用 --app-key 参数指定");
        }
        if (hiveTable == null || hiveTable.isEmpty()) {
            throw new IllegalArgumentException("Hive表名不能为空，请使用 --hive-table 参数指定");
        }
        if (partitionDate == null || partitionDate.isEmpty()) {
            throw new IllegalArgumentException("分区日期不能为空，请使用 --partition-date 参数指定");
        }
        if (batchSize <= 0 || batchSize > 50) {
            throw new IllegalArgumentException("批次大小必须在1-50之间，建议不超过20");
        }
        if (!"json".equals(reportMode) && !"list".equals(reportMode)) {
            throw new IllegalArgumentException("上报模式必须是 'json' 或 'list'");
        }
    }

    @Override
    public String toString() {
        return "ReporterConfig{" +
                "apiBaseUrl='" + apiBaseUrl + '\'' +
                ", appKey='" + (appKey != null ? "***" : "null") + '\'' +
                ", hiveTable='" + hiveTable + '\'' +
                ", partitionDate='" + partitionDate + '\'' +
                ", batchSize=" + batchSize +
                ", reportMode='" + reportMode + '\'' +
                ", connectTimeout=" + connectTimeout +
                ", socketTimeout=" + socketTimeout +
                ", maxRetries=" + maxRetries +
                ", dryRun=" + dryRun +
                '}';
    }
}
