from environment_setup import t_env, col

job_events_initialization_ddl = """
CREATE TABLE job_events_initialization (
    event_time BIGINT,
    event_time_ltz AS TO_TIMESTAMP_LTZ(event_time / 1000, 3),
    WATERMARK FOR event_time_ltz AS event_time_ltz - INTERVAL '0.001' SECOND,
    missing_info BIGINT,
    job_ID BIGINT,
    event_type TINYINT,
    user_name STRING,
    scheduling_class TINYINT,
    job_name STRING,
    logical_job_name STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'job_events_initialization',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'my_consumer_group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
)
"""

job_events_ddl = """
CREATE TABLE job_events (
    event_time BIGINT,
    event_time_ltz AS TO_TIMESTAMP_LTZ(event_time / 1000, 3),
    WATERMARK FOR event_time_ltz AS event_time_ltz - INTERVAL '0.001' SECOND,
    missing_info BIGINT,
    job_ID BIGINT,
    event_type TINYINT,
    user_name STRING,
    scheduling_class TINYINT,
    job_name STRING,
    logical_job_name STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'job_events',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'my_consumer_group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
)
"""

t_env.execute_sql(job_events_initialization_ddl)
t_env.execute_sql(job_events_ddl)

job_events_initialization = t_env.from_path('job_events_initialization') \
    .where(col('event_type') == 0).drop_columns(col('event_type'))

job_events = t_env.from_path('job_events') \
    .where(col('event_type') == 0).drop_columns(col('event_type'))

job_events_final = job_events_initialization \
    .union_all(job_events) \
    .drop_columns(col('missing_info')) \
    .rename_columns(
        col('user_name').alias('job_user_name'),
        col('scheduling_class').alias('job_scheduling_class')
    )