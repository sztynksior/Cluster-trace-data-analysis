from environment_setup import t_env, col, Row, DataTypes, udf

task_events_ddl = """
CREATE TABLE task_events (
    event_time BIGINT,
    event_time_ltz AS TO_TIMESTAMP_LTZ(event_time / 1000, 3),
    WATERMARK FOR event_time_ltz AS event_time_ltz - INTERVAL '0.001' SECOND,
    missing_info BIGINT,
    job_ID BIGINT,
    task_index BIGINT,
    machine_ID BIGINT,
    event_type TINYINT,
    user_name STRING,
    scheduling_class TINYINT,
    priority TINYINT,
    CPU_request FLOAT,
    memory_request FLOAT,
    disk_space_request FLOAT,
    different_machines_restriction BOOLEAN
) WITH (
    'connector' = 'kafka',
    'topic' = 'task_events',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'my_consumer_group',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
)
"""

def is_evicted(row: Row) -> Row:
    return Row(row.event_time, row.job_ID, row.task_index, row.event_type == 2)

is_evicted = udf(is_evicted, result_type=DataTypes.ROW([
        DataTypes.FIELD("end_time", DataTypes.BIGINT()),
        DataTypes.FIELD("job_ID", DataTypes.BIGINT()),
        DataTypes.FIELD("task_index", DataTypes.BIGINT()),
        DataTypes.FIELD("evicted", DataTypes.BOOLEAN())
    ]))

t_env.execute_sql(task_events_ddl)

t_env.create_temporary_view(
    'test', \
    t_env.from_path('task_events') \
        .where((col('event_type') == 2) | (col('event_type') == 4)) \
        .map(is_evicted)
)
t_env.from_path('test').execute().print()