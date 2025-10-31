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
    'scheduled_task_events', \
    t_env.from_path('task_events') \
        .where(col('event_type') == 1) \
        .drop_columns(col('event_type'), col('missing_info'))
        .rename_columns(col('event_time').alias('schedule_time'))
)

t_env.create_temporary_view(
    'ended_task_events', \
    t_env.from_path('task_events') \
        .where((col('event_type') == 2) | (col('event_type') == 4)) \
        .map(is_evicted)
)

t_env.create_temporary_view(
    'schedule_with_end_times', 
    t_env.sql_query("""
        SELECT *
        FROM ended_task_events AS ended
        JOIN scheduled_task_events AS scheduled
        ON ended.job_ID = scheduled.job_ID AND ended.task_index = scheduled.task_index AND ended.end_time >= scheduled.schedule_time
    """).drop_columns(col('job_ID0'), col('task_index0'))
)

t_env.create_temporary_view(
    'join_proc_times',
    t_env.sql_query("SELECT *, PROCTIME() AS join_time FROM schedule_with_end_times")
)

t_env.create_temporary_view(
    'corresponding_schedule_times',
    t_env.sql_query("""
        SELECT
            window_start, 
            window_end,
            job_ID, 
            task_index, 
            end_time, 
            MAX(schedule_time) AS max_schedule_time
        FROM TUMBLE (TABLE join_proc_times, DESCRIPTOR(join_time), INTERVAL '1' SECOND)
        GROUP BY window_start, window_end, job_ID, task_index, end_time
    """).drop_columns(col('window_start'), col('window_end'))
)

task_events_final = t_env.sql_query("""
    SELECT *
    FROM schedule_with_end_times AS scheduled
    JOIN corresponding_schedule_times AS cores
    ON scheduled.job_ID = cores.job_ID AND scheduled.task_index = cores.task_index AND scheduled.end_time = cores.end_time AND scheduled.schedule_time = cores.max_schedule_time
""").drop_columns(col('max_schedule_time'), col('job_ID0'), col('task_index0'), col('end_time0'), col('end_time'))
print(task_events_final.get_schema())
task_events_final.execute().print()