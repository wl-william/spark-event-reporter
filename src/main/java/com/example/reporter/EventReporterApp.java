package com.example.reporter;

import com.example.reporter.client.HttpReporter;
import com.example.reporter.config.ReporterConfig;
import com.example.reporter.model.EventData;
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
 * Spark事件上报应用主入口
 * 从Hive表读取数据后调用火山引擎接口上报
 */
public class EventReporterApp {
    private static final Logger logger = LoggerFactory.getLogger(EventReporterApp.class);

    public static void main(String[] args) {
        logger.info("========== 事件上报任务开始 ==========");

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
                .appName("EventReporter-" + config.getPartitionDate())
                .enableHiveSupport()
                .getOrCreate();

        try {
            // 执行上报任务
            runReportJob(spark, config);
            logger.info("========== 事件上报任务完成 ==========");
        } catch (Exception e) {
            logger.error("事件上报任务失败", e);
            System.exit(1);
        } finally {
            spark.stop();
        }
    }

    /**
     * 执行上报任务
     */
    private static void runReportJob(SparkSession spark, ReporterConfig config) {
        // 构建SQL查询
        String sql = String.format(
                "SELECT user_id, event_time, event_key, params FROM %s WHERE dt = '%s'",
                config.getHiveTable(),
                config.getPartitionDate()
        );

        logger.info("执行SQL: {}", sql);

        // 从Hive读取数据
        Dataset<Row> df = spark.sql(sql);

        long totalCount = df.count();
        logger.info("读取数据总量: {}", totalCount);

        if (totalCount == 0) {
            logger.warn("没有数据需要上报");
            return;
        }

        // 根据上报模式选择处理方式
        if ("json".equals(config.getReportMode())) {
            // /v2/event/json 模式：逐条上报
            reportUsingJsonMode(df, config);
        } else {
            // /v2/event/list 模式：批量上报
            reportUsingListMode(df, config);
        }
    }

    /**
     * 使用 /v2/event/json 接口逐条上报
     */
    private static void reportUsingJsonMode(Dataset<Row> df, ReporterConfig config) {
        logger.info("使用 /v2/event/json 模式上报");

        final String apiBaseUrl = config.getApiBaseUrl();
        final String appKey = config.getAppKey();
        final int connectTimeout = config.getConnectTimeout();
        final int socketTimeout = config.getSocketTimeout();
        final int maxRetries = config.getMaxRetries();
        final boolean dryRun = config.isDryRun();

        df.foreachPartition((ForeachPartitionFunction<Row>) iterator -> {
            HttpReporter reporter = new HttpReporter(apiBaseUrl, appKey,
                    connectTimeout, socketTimeout, maxRetries);

            int successCount = 0;
            int failCount = 0;

            while (iterator.hasNext()) {
                Row row = iterator.next();
                EventData eventData = rowToEventData(row);
                ReportPayload payload = buildPayload(eventData);

                if (dryRun) {
                    logger.info("[DRY-RUN] 模拟上报: userId={}, event={}",
                            eventData.getUserId(), eventData.getEventKey());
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

            logger.info("分区处理完成: 成功={}, 失败={}", successCount, failCount);
        });
    }

    /**
     * 使用 /v2/event/list 接口批量上报
     */
    private static void reportUsingListMode(Dataset<Row> df, ReporterConfig config) {
        logger.info("使用 /v2/event/list 模式上报, 批次大小: {}", config.getBatchSize());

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

            List<ReportPayload> batch = new ArrayList<>();
            int successBatchCount = 0;
            int failBatchCount = 0;

            while (iterator.hasNext()) {
                Row row = iterator.next();
                EventData eventData = rowToEventData(row);
                ReportPayload payload = buildPayload(eventData);
                batch.add(payload);

                // 达到批次大小时执行上报
                if (batch.size() >= batchSize) {
                    if (dryRun) {
                        logger.info("[DRY-RUN] 模拟批量上报 {} 条数据", batch.size());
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

            // 处理剩余数据
            if (!batch.isEmpty()) {
                if (dryRun) {
                    logger.info("[DRY-RUN] 模拟批量上报剩余 {} 条数据", batch.size());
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

            logger.info("分区处理完成: 成功批次={}, 失败批次={}", successBatchCount, failBatchCount);
        });
    }

    /**
     * 将Row转换为EventData
     */
    private static EventData rowToEventData(Row row) {
        EventData eventData = new EventData();
        eventData.setUserId(row.isNullAt(0) ? null : row.getString(0));
        eventData.setEventTime(row.isNullAt(1) ? null : row.getString(1));
        eventData.setEventKey(row.isNullAt(2) ? null : row.getString(2));
        eventData.setParams(row.isNullAt(3) ? null : row.getString(3));
        return eventData;
    }

    /**
     * 构建上报请求体
     */
    private static ReportPayload buildPayload(EventData eventData) {
        // 构建User
        User user = new User(eventData.getUserId());

        // 构建Event
        Event event = new Event();
        event.setEvent(eventData.getEventKey());
        event.setParams(eventData.getParams());
        event.setLocal_time_ms(parseEventTime(eventData.getEventTime()));

        // 构建Payload
        ReportPayload payload = new ReportPayload();
        payload.setUser(user);
        payload.setHeader(new HashMap<>()); // header为空
        payload.setEvents(Collections.singletonList(event));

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
            // 尝试解析多种日期格式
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

            // 尝试直接解析为long
            return Long.parseLong(eventTime);
        } catch (Exception e) {
            logger.warn("无法解析事件时间: {}, 使用当前时间", eventTime);
            return System.currentTimeMillis();
        }
    }

    /**
     * 打印使用说明
     */
    private static void printUsage() {
        System.out.println("使用方法:");
        System.out.println("  spark-submit --class com.example.reporter.EventReporterApp \\");
        System.out.println("    spark-event-reporter.jar \\");
        System.out.println("    --api-url <API基础URL> \\");
        System.out.println("    --app-key <AppKey> \\");
        System.out.println("    --hive-table <Hive表名> \\");
        System.out.println("    --partition-date <分区日期> \\");
        System.out.println("    [--batch-size <批次大小>] \\");
        System.out.println("    [--report-mode <json|list>] \\");
        System.out.println("    [--connect-timeout <连接超时毫秒>] \\");
        System.out.println("    [--socket-timeout <读取超时毫秒>] \\");
        System.out.println("    [--max-retries <最大重试次数>] \\");
        System.out.println("    [--dry-run]");
        System.out.println();
        System.out.println("参数说明:");
        System.out.println("  --api-url         火山引擎API基础URL (必填)");
        System.out.println("  --app-key         应用AppKey (必填)");
        System.out.println("  --hive-table      Hive表名，如 dwd.dwd_discoverpage_poc_d (必填)");
        System.out.println("  --partition-date  分区日期，如 2026-01-27 (必填)");
        System.out.println("  --batch-size      批次大小，默认20，最大50");
        System.out.println("  --report-mode     上报模式: json或list，默认list");
        System.out.println("  --connect-timeout 连接超时毫秒，默认5000");
        System.out.println("  --socket-timeout  读取超时毫秒，默认10000");
        System.out.println("  --max-retries     最大重试次数，默认3");
        System.out.println("  --dry-run         干运行模式，不实际发送请求");
        System.out.println();
        System.out.println("示例:");
        System.out.println("  spark-submit --class com.example.reporter.EventReporterApp \\");
        System.out.println("    spark-event-reporter.jar \\");
        System.out.println("    --api-url https://mcs.volceapplog.com \\");
        System.out.println("    --app-key your_app_key \\");
        System.out.println("    --hive-table dwd.dwd_discoverpage_poc_d \\");
        System.out.println("    --partition-date 2026-01-27 \\");
        System.out.println("    --batch-size 20 \\");
        System.out.println("    --report-mode list");
    }
}
