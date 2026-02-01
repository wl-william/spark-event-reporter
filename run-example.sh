#!/bin/bash

# Spark事件上报任务启动脚本示例

# 配置参数
API_BASE_URL="https://mcs.volceapplog.com"  # 火山引擎API地址
APP_KEY="your_app_key_here"                  # 应用AppKey
HIVE_TABLE="dwd.dwd_discoverpage_poc_d"     # Hive表名
PARTITION_DATE="2026-01-27"                  # 分区日期
BATCH_SIZE=20                                # 批次大小
REPORT_MODE="list"                           # 上报模式: json 或 list

# Spark配置
SPARK_MASTER="yarn"
DEPLOY_MODE="cluster"
EXECUTOR_MEMORY="4g"
EXECUTOR_CORES=2
NUM_EXECUTORS=10

# JAR包路径
JAR_PATH="./target/spark-event-reporter-1.0-SNAPSHOT.jar"

# 主类（可选择基础版或优化版）
# 基础版: com.example.reporter.EventReporterApp
# 优化版: com.example.reporter.EventReporterOptimizedApp
MAIN_CLASS="com.example.reporter.EventReporterApp"

# 执行Spark任务
spark-submit \
    --master ${SPARK_MASTER} \
    --deploy-mode ${DEPLOY_MODE} \
    --executor-memory ${EXECUTOR_MEMORY} \
    --executor-cores ${EXECUTOR_CORES} \
    --num-executors ${NUM_EXECUTORS} \
    --class ${MAIN_CLASS} \
    ${JAR_PATH} \
    --api-url ${API_BASE_URL} \
    --app-key ${APP_KEY} \
    --hive-table ${HIVE_TABLE} \
    --partition-date ${PARTITION_DATE} \
    --batch-size ${BATCH_SIZE} \
    --report-mode ${REPORT_MODE}

# 如果需要干运行模式（不实际发送请求），添加 --dry-run 参数
# spark-submit ... --dry-run
