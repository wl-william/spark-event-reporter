# Spark Event Reporter

从Hive表读取事件数据，上报到火山引擎增长分析(DataFinder)平台。

## 功能特性

- 支持从Hive表读取事件数据
- 支持 `/v2/event/json` 单条上报接口
- 支持 `/v2/event/list` 批量上报接口
- 支持按用户聚合事件（优化版）
- 支持重试机制
- 支持干运行模式

## 项目结构

```
spark-event-reporter/
├── pom.xml
├── run-example.sh
├── README.md
└── src/main/java/com/example/reporter/
    ├── EventReporterApp.java           # 基础版主程序
    ├── EventReporterOptimizedApp.java  # 优化版主程序（按用户聚合）
    ├── client/
    │   └── HttpReporter.java           # HTTP上报客户端
    ├── config/
    │   └── ReporterConfig.java         # 配置类
    └── model/
        ├── EventData.java              # 事件数据模型
        └── ReportPayload.java          # 上报请求体模型
```

## 编译打包

```bash
cd spark-event-reporter
mvn clean package -DskipTests
```

生成的JAR包位于: `target/spark-event-reporter-1.0-SNAPSHOT.jar`

## 使用方法

### 命令行参数

| 参数 | 必填 | 默认值 | 说明 |
|------|------|--------|------|
| --api-url | 是 | - | 火山引擎API基础URL |
| --app-key | 是 | - | 应用AppKey |
| --hive-table | 是 | - | Hive表名 |
| --partition-date | 是 | - | 分区日期 |
| --batch-size | 否 | 20 | 批次大小(1-50) |
| --report-mode | 否 | list | 上报模式(json/list) |
| --connect-timeout | 否 | 5000 | 连接超时(ms) |
| --socket-timeout | 否 | 10000 | 读取超时(ms) |
| --max-retries | 否 | 3 | 最大重试次数 |
| --dry-run | 否 | false | 干运行模式 |

### 基础版运行示例

```bash
spark-submit \
    --master yarn \
    --deploy-mode cluster \
    --executor-memory 4g \
    --executor-cores 2 \
    --num-executors 10 \
    --class com.example.reporter.EventReporterApp \
    spark-event-reporter-1.0-SNAPSHOT.jar \
    --api-url https://mcs.volceapplog.com \
    --app-key your_app_key \
    --hive-table dwd.dwd_discoverpage_poc_d \
    --partition-date 2026-01-27 \
    --batch-size 20 \
    --report-mode list
```

### 优化版运行示例（按用户聚合事件）

```bash
spark-submit \
    --master yarn \
    --deploy-mode cluster \
    --executor-memory 4g \
    --executor-cores 2 \
    --num-executors 10 \
    --class com.example.reporter.EventReporterOptimizedApp \
    spark-event-reporter-1.0-SNAPSHOT.jar \
    --api-url https://mcs.volceapplog.com \
    --app-key your_app_key \
    --hive-table dwd.dwd_discoverpage_poc_d \
    --partition-date 2026-01-27 \
    --batch-size 20 \
    --report-mode list
```

## 上报接口说明

### /v2/event/json

单条上报接口，每次请求上报一个用户的事件（可包含多个事件）。

请求示例:
```json
{
    "user": {
        "user_unique_id": "user_id_001"
    },
    "header": {},
    "events": [
        {
            "event": "element_click",
            "params": "{\"click_type\":\"套餐页面\"}",
            "local_time_ms": 1769150458029
        }
    ]
}
```

### /v2/event/list

批量上报接口，每次请求可上报多个用户的事件。

请求示例:
```json
[
    {
        "user": {"user_unique_id": "user_001"},
        "header": {},
        "events": [{"event": "click", "params": "{}", "local_time_ms": 1769150458029}]
    },
    {
        "user": {"user_unique_id": "user_002"},
        "header": {},
        "events": [{"event": "view", "params": "{}", "local_time_ms": 1769150458030}]
    }
]
```

## 注意事项

1. 单次上报events数建议控制在20条以内，超过50条会返回413错误
2. 使用 `/v2/event/list` 接口时，json数目建议控制在20条以内
3. 请求头需要包含 `Content-Type: application/json` 和 `X-MCS-AppKey`
4. 建议先使用 `--dry-run` 模式验证数据格式

## Hive表结构要求

程序期望Hive表包含以下字段:

| 字段 | 类型 | 说明 |
|------|------|------|
| user_id | STRING | 用户ID |
| event_time | STRING | 事件时间 |
| event_key | STRING | 事件名称 |
| params | STRING | 事件参数(JSON字符串) |
| dt | STRING | 分区字段 |

## DolphinScheduler 调度配置

### 部署准备

1. **编译打包**
```bash
cd spark-event-reporter
mvn clean package -DskipTests
```

2. **上传JAR包到HDFS**
```bash
hdfs dfs -mkdir -p /apps/spark
hdfs dfs -put target/spark-event-reporter-1.0-SNAPSHOT.jar /apps/spark/
```

### 方案一：SPARK 任务类型（推荐）

在DolphinScheduler中创建工作流，添加SPARK类型任务。

**任务基本配置：**

| 配置项 | 值 |
|--------|-----|
| 程序类型 | JAVA |
| Spark版本 | SPARK2 |
| 主函数的Class | `com.example.reporter.EventReporterApp` |
| 主程序包 | `hdfs:///apps/spark/spark-event-reporter-1.0-SNAPSHOT.jar` |
| 部署方式 | cluster |

**资源配置：**

| 配置项 | 值 |
|--------|-----|
| Driver核心数 | 2 |
| Driver内存 | 2G |
| Executor数量 | 10 |
| Executor内存 | 4G |
| Executor核心数 | 2 |

**主程序参数：**
```
--api-url ${api_url} --app-key ${app_key} --hive-table ${hive_table} --partition-date ${partition_date} --batch-size ${batch_size} --report-mode list
```

**全局参数配置：**

| 参数名 | 值 | 说明 |
|--------|-----|------|
| api_url | https://mcs.volceapplog.com | API地址 |
| app_key | your_app_key | 应用AppKey |
| hive_table | dwd.dwd_discoverpage_poc_d | Hive表名 |
| partition_date | $[yyyy-MM-dd-1] | T+1日期 |
| batch_size | 20 | 批次大小 |

### 方案二：SHELL 任务类型

创建Shell脚本任务，更加灵活可控。

**脚本内容：**
```bash
#!/bin/bash

# 参数配置
API_URL="${api_url}"
APP_KEY="${app_key}"
HIVE_TABLE="${hive_table}"
PARTITION_DATE="${partition_date}"
BATCH_SIZE="${batch_size:-20}"
REPORT_MODE="${report_mode:-list}"

# JAR包路径
JAR_PATH="hdfs:///apps/spark/spark-event-reporter-1.0-SNAPSHOT.jar"

# 主类
MAIN_CLASS="com.example.reporter.EventReporterApp"

echo "=========================================="
echo "开始执行事件上报任务"
echo "分区日期: ${PARTITION_DATE}"
echo "Hive表: ${HIVE_TABLE}"
echo "=========================================="

spark-submit \
    --master yarn \
    --deploy-mode cluster \
    --name "EventReporter-${PARTITION_DATE}" \
    --driver-memory 2g \
    --driver-cores 2 \
    --executor-memory 4g \
    --executor-cores 2 \
    --num-executors 10 \
    --conf spark.dynamicAllocation.enabled=false \
    --conf spark.yarn.maxAppAttempts=2 \
    --conf spark.sql.hive.metastore.version=2.3.0 \
    --conf spark.sql.hive.metastore.jars=builtin \
    --class ${MAIN_CLASS} \
    ${JAR_PATH} \
    --api-url ${API_URL} \
    --app-key ${APP_KEY} \
    --hive-table ${HIVE_TABLE} \
    --partition-date ${PARTITION_DATE} \
    --batch-size ${BATCH_SIZE} \
    --report-mode ${REPORT_MODE}

# 检查执行结果
if [ $? -eq 0 ]; then
    echo "事件上报任务执行成功"
    exit 0
else
    echo "事件上报任务执行失败"
    exit 1
fi
```

### 工作流设计

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   数据质量检查   │────▶│  Spark上报任务   │────▶│   结果通知      │
│   (SHELL/SQL)   │     │  (SPARK/SHELL)  │     │   (HTTP/邮件)   │
└─────────────────┘     └─────────────────┘     └─────────────────┘
```

**前置数据检查任务（可选，SQL类型）：**
```sql
-- 检查数据是否就绪
SELECT COUNT(*) as cnt
FROM dwd.dwd_discoverpage_poc_d
WHERE dt = '${partition_date}'
HAVING cnt > 0
```

### 定时调度配置

| 配置项 | 建议值 |
|--------|--------|
| 调度周期 | 每日 |
| 定时表达式 | `0 30 2 * * ?` (每天凌晨2:30) |
| 失败重试次数 | 2 |
| 失败重试间隔 | 5分钟 |
| 超时告警 | 60分钟 |
| 告警方式 | 邮件/钉钉 |

### DolphinScheduler 时间参数

| 参数表达式 | 说明 | 示例 |
|------------|------|------|
| `$[yyyy-MM-dd-1]` | 昨天日期 | 2026-01-26 |
| `$[yyyy-MM-dd]` | 今天日期 | 2026-01-27 |
| `$[yyyyMMdd-1]` | 昨天(无分隔符) | 20260126 |

### 配置步骤

1. **资源中心** → 创建文件 → 上传Shell脚本（如使用Shell方案）
2. **项目管理** → 工作流定义 → 创建工作流
3. 拖拽 SPARK/SHELL 节点 → 配置参数
4. 保存并上线工作流
5. **定时管理** → 创建定时 → 配置cron表达式
6. 启动定时调度

## 参考文档

- [火山引擎增长分析 HTTP API文档](https://www.volcengine.com/docs/84129/1261781)
- [DolphinScheduler 官方文档](https://dolphinscheduler.apache.org/zh-cn/docs)
