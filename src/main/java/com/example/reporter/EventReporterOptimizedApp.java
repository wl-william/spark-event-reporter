package com.example.reporter;

import com.example.reporter.client.HttpReporter;
import com.example.reporter.config.ReporterConfig;
import com.example.reporter.model.ReportPayload;
import com.example.reporter.model.ReportPayload.Event;
import com.example.reporter.model.ReportPayload.User;
import org.apache.spark.api.java.function.ForeachPartitionFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.*;

/**
 * Spark事件上报应用（优化版）
 * 支持按用户聚合事件，将同一用户的多个事件合并到一个请求中
 */
public class EventReporterOptimizedApp {
    private static final Logger logger = LoggerFactory.getLogger(EventReporterOptimizedApp.class);

    // 单个用户最大事件数
    private static final int MAX_EVENTS_PER_USER = 20;

    public static void main(String[] args) {
        logger.info("========== 事件上报任务开始(优化版) ==========");

        // 解析配置
        ReporterConfig config = ReporterConfig.fromArgs(args);
        try {
            config.validate();
        } catch (IllegalArgumentException e) {
            logger.error("配置验证失败: {}", e.getMessage());
            printUsage();
            System.exit(1);
        }

        logger.info("配置信息: {}", config);

        // 创建SparkSession
        SparkSession spark = SparkSession.builder()
                .appName("EventReporterOptimized-" + config.getPartitionDate())
                .enableHiveSupport()
                .getOrCreate();

        try {
            runReportJob(spark, config);
            logger.info("========== 事件上报任务完成 ==========");
        } catch (Exception e) {
            logger.error("事件上报任务失败", e);
            System.exit(1);
        } finally {
            spark.stop();
        }
    }

    private static void runReportJob(SparkSession spark, ReporterConfig config) {
        // 构建SQL查询，按用户排序以便聚合
        String sql = String.format(
                "SELECT user_id, event_time, event_key, params FROM %s WHERE dt = '%s' ORDER BY user_id, event_time",
                config.getHiveTable(),
                config.getPartitionDate()
        );

        logger.info("执行SQL: {}", sql);

        Dataset<Row> df = spark.sql(sql);

        long totalCount = df.count();
        logger.info("读取数据总量: {}", totalCount);

        if (totalCount == 0) {
            logger.warn("没有数据需要上报");
            return;
        }

        if ("json".equals(config.getReportMode())) {
            reportUsingJsonModeAggregated(df, config);
        } else {
            reportUsingListModeAggregated(df, config);
        }
    }

    /**
     * 使用 /v2/event/json 接口上报（按用户聚合事件）
     */
    private static void reportUsingJsonModeAggregated(Dataset<Row> df, ReporterConfig config) {
        logger.info("使用 /v2/event/json 模式上报（按用户聚合）");

        final String apiBaseUrl = config.getApiBaseUrl();
        final String appKey = config.getAppKey();
        final int connectTimeout = config.getConnectTimeout();
        final int socketTimeout = config.getSocketTimeout();
        final int maxRetries = config.getMaxRetries();
        final boolean dryRun = config.isDryRun();

        df.foreachPartition((ForeachPartitionFunction<Row>) iterator -> {
            HttpReporter reporter = new HttpReporter(apiBaseUrl, appKey,
                    connectTimeout, socketTimeout, maxRetries);

            String currentUserId = null;
            List<Event> userEvents = new ArrayList<>();
            int successCount = 0;
            int failCount = 0;
            int totalEvents = 0;

            while (iterator.hasNext()) {
                Row row = iterator.next();
                String userId = row.isNullAt(0) ? "" : row.getString(0);
                Event event = buildEvent(row);
                totalEvents++;

                // 用户ID变化或事件数达到上限时，先上报之前的数据
                if (currentUserId != null &&
                        (!currentUserId.equals(userId) || userEvents.size() >= MAX_EVENTS_PER_USER)) {
                    ReportPayload payload = buildPayloadWithEvents(currentUserId, userEvents);

                    if (dryRun) {
                        logger.info("[DRY-RUN] 模拟上报: userId={}, events={}",
                                currentUserId, userEvents.size());
                        successCount++;
                    } else {
                        boolean success = reporter.reportEventJson(payload);
                        if (success) {
                            successCount++;
                        } else {
                            failCount++;
                        }
                    }
                    userEvents.clear();
                }

                currentUserId = userId;
                userEvents.add(event);
            }

            // 处理最后一批数据
            if (currentUserId != null && !userEvents.isEmpty()) {
                ReportPayload payload = buildPayloadWithEvents(currentUserId, userEvents);

                if (dryRun) {
                    logger.info("[DRY-RUN] 模拟上报: userId={}, events={}",
                            currentUserId, userEvents.size());
                    successCount++;
                } else {
                    boolean success = reporter.reportEventJson(payload);
                    if (success) {
                        successCount++;
                    } else {
                        failCount++;
                    }
                }
            }

            logger.info("分区处理完成: 总事件数={}, 成功请求={}, 失败请求={}",
                    totalEvents, successCount, failCount);
        });
    }

    /**
     * 使用 /v2/event/list 接口批量上报（按用户聚合事件）
     */
    private static void reportUsingListModeAggregated(Dataset<Row> df, ReporterConfig config) {
        logger.info("使用 /v2/event/list 模式上报（按用户聚合），批次大小: {}", config.getBatchSize());

        final String apiBaseUrl = config.getApiBaseUrl();
        final String appKey = config.getAppKey();
        final int batchSize = config.getBatchSize();
        final int connectTimeout = config.getConnectTimeout();
        final int socketTimeout = config.getSocketTimeout();
        final int maxRetries = config.getMaxRetries();
        final boolean dryRun = config.isDryRun();

        df.foreachPartition((ForeachPartitionFunction<Row>) iterator -> {
            HttpReporter reporter = new HttpReporter(apiBaseUrl, appKey,
                    connectTimeout, socketTimeout, maxRetries);

            String currentUserId = null;
            List<Event> userEvents = new ArrayList<>();
            List<ReportPayload> batch = new ArrayList<>();
            int successBatchCount = 0;
            int failBatchCount = 0;
            int totalEvents = 0;

            while (iterator.hasNext()) {
                Row row = iterator.next();
                String userId = row.isNullAt(0) ? "" : row.getString(0);
                Event event = buildEvent(row);
                totalEvents++;

                // 用户ID变化或事件数达到上限时
                if (currentUserId != null &&
                        (!currentUserId.equals(userId) || userEvents.size() >= MAX_EVENTS_PER_USER)) {

                    // 将当前用户的事件打包
                    ReportPayload payload = buildPayloadWithEvents(currentUserId, userEvents);
                    batch.add(payload);
                    userEvents.clear();

                    // 批次满时上报
                    if (batch.size() >= batchSize) {
                        if (dryRun) {
                            logger.info("[DRY-RUN] 模拟批量上报 {} 个用户的数据", batch.size());
                            successBatchCount++;
                        } else {
                            boolean success = reporter.reportEventList(batch);
                            if (success) {
                                successBatchCount++;
                            } else {
                                failBatchCount++;
                            }
                        }
                        batch.clear();
                    }
                }

                currentUserId = userId;
                userEvents.add(event);
            }

            // 处理最后一个用户的事件
            if (currentUserId != null && !userEvents.isEmpty()) {
                ReportPayload payload = buildPayloadWithEvents(currentUserId, userEvents);
                batch.add(payload);
            }

            // 上报剩余批次
            if (!batch.isEmpty()) {
                if (dryRun) {
                    logger.info("[DRY-RUN] 模拟批量上报剩余 {} 个用户的数据", batch.size());
                    successBatchCount++;
                } else {
                    boolean success = reporter.reportEventList(batch);
                    if (success) {
                        successBatchCount++;
                    } else {
                        failBatchCount++;
                    }
                }
            }

            logger.info("分区处理完成: 总事件数={}, 成功批次={}, 失败批次={}",
                    totalEvents, successBatchCount, failBatchCount);
        });
    }

    /**
     * 从Row构建Event对象
     */
    private static Event buildEvent(Row row) {
        String eventTime = row.isNullAt(1) ? null : row.getString(1);
        String eventKey = row.isNullAt(2) ? null : row.getString(2);
        String params = row.isNullAt(3) ? null : row.getString(3);

        Event event = new Event();
        event.setEvent(eventKey);
        event.setParams(params);
        event.setLocal_time_ms(parseEventTime(eventTime));
        return event;
    }

    /**
     * 构建包含多个事件的上报请求体
     */
    private static ReportPayload buildPayloadWithEvents(String userId, List<Event> events) {
        User user = new User(userId);

        ReportPayload payload = new ReportPayload();
        payload.setUser(user);
        payload.setHeader(new HashMap<>());
        payload.setEvents(new ArrayList<>(events));

        return payload;
    }

    /**
     * 解析事件时间为毫秒时间戳
     */
    private static Long parseEventTime(String eventTime) {
        if (eventTime == null || eventTime.isEmpty()) {
            return System.currentTimeMillis();
        }

        try {
            String[] patterns = {
                    "yyyy-MM-dd HH:mm:ss.SSS",
                    "yyyy-MM-dd HH:mm:ss",
                    "yyyy-MM-dd'T'HH:mm:ss.SSS",
                    "yyyy-MM-dd'T'HH:mm:ss"
            };

            for (String pattern : patterns) {
                try {
                    SimpleDateFormat sdf = new SimpleDateFormat(pattern);
                    Date date = sdf.parse(eventTime);
                    return date.getTime();
                } catch (ParseException ignored) {
                }
            }

            return Long.parseLong(eventTime);
        } catch (Exception e) {
            return System.currentTimeMillis();
        }
    }

    private static void printUsage() {
        System.out.println("使用方法（优化版 - 支持按用户聚合事件）:");
        System.out.println("  spark-submit --class com.example.reporter.EventReporterOptimizedApp \\");
        System.out.println("    spark-event-reporter.jar \\");
        System.out.println("    --api-url <API基础URL> \\");
        System.out.println("    --app-key <AppKey> \\");
        System.out.println("    --hive-table <Hive表名> \\");
        System.out.println("    --partition-date <分区日期> \\");
        System.out.println("    [--batch-size <批次大小>] \\");
        System.out.println("    [--report-mode <json|list>] \\");
        System.out.println("    [--dry-run]");
    }
}
