from environment_setup import t_env, col
from task_events import task_events_final
from machine_events import machine_events_final
from job_events import job_events_final

# training_data_sink_ddl = """

# """
# t_env.execute_sql(training_data_sink_ddl)

t_env.create_temporary_view('task_events_final', task_events_final)
t_env.create_temporary_view('machine_events_final', machine_events_final)
t_env.create_temporary_view('job_events_final', job_events_final)

t_env.create_temporary_view(
    'joined_with_machines', 
    t_env.sql_query("""
        SELECT *
        FROM task_events_final as tasks
        JOIN machine_events_final as machines
        ON tasks.machine_ID = machines.machine_ID AND tasks.schedule_time >= machines.event_time
    """).drop_columns(col('machine_ID0'))
)

t_env.create_temporary_view(
    'joined_with_machines_proc_times',
    t_env.sql_query("SELECT *, PROCTIME() AS join_time FROM joined_with_machines")
)

t_env.create_temporary_view(
    'corresponding_machines',
    t_env.sql_query("""
    SELECT
        window_start, 
        window_end,
        job_ID, 
        task_index, 
        schedule_time,
        machine_ID,
        MAX(event_time) AS max_machine_event_time
    FROM TUMBLE (TABLE joined_with_machines_proc_times, DESCRIPTOR(join_time), INTERVAL '1' SECOND)
    GROUP BY window_start, window_end, job_ID, task_index, schedule_time, machine_ID
""").drop_columns(col('window_start'), col('window_end'))
)

t_env.create_temporary_view(
    'training_data_with_machines',
    t_env.sql_query("""
        SELECT *
        FROM joined_with_machines as joined
        JOIN corresponding_machines as cores
        ON joined.job_ID = cores.job_ID AND joined.task_index = cores.task_index AND joined.machine_ID = cores.machine_ID AND joined.event_time = cores.max_machine_event_time
    """).drop_columns(
            col('max_machine_event_time'), 
            col('machine_ID0'), 
            col('event_time'), 
            col('event_time_ltz'),
            col('event_time_ltz0'),
            col('machine_ID'), 
            col('job_ID0'), 
            col('task_index0'), 
            col('schedule_time0')
        )
)

t_env.create_temporary_view(
    'joined_with_jobs', 
    t_env.sql_query("""
        SELECT *
        FROM training_data_with_machines as training
        JOIN job_events_final as jobs
        ON training.job_ID = jobs.job_ID AND training.schedule_time >= jobs.event_time
    """).drop_columns(col('job_ID0'))
)

t_env.create_temporary_view(
    'joined_with_jobs_proc_times',
    t_env.sql_query("SELECT *, PROCTIME() AS join_time FROM joined_with_jobs")
)

t_env.create_temporary_view(
    'corresponding_jobs',
    t_env.sql_query("""
    SELECT
        window_start, 
        window_end,
        job_ID, 
        task_index, 
        schedule_time,
        MAX(event_time) AS max_job_event_time
    FROM TUMBLE (TABLE joined_with_jobs_proc_times, DESCRIPTOR(join_time), INTERVAL '1' SECOND)
    GROUP BY window_start, window_end, job_ID, task_index, schedule_time
""").drop_columns(col('window_start'), col('window_end'))
)

t_env.create_temporary_view(
    'training_data_with_jobs',
    t_env.sql_query("""
        SELECT *
        FROM joined_with_jobs as joined
        JOIN corresponding_jobs as cores
        ON joined.job_ID = cores.job_ID AND joined.task_index = cores.task_index AND joined.event_time = cores.max_job_event_time
    """).drop_columns(
            col('max_job_event_time'), 
            col('job_ID0'), 
            col('event_time'), 
            col('event_time_ltz'),
            col('schedule_time0'),
            col('task_index0')
        )
)

training_data = t_env.from_path('training_data_with_jobs') \
    .drop_columns(col('job_ID'), col('task_index'), col('schedule_time')) \
    .rename_columns(col('user_name').alias('task_user_name'), col('scheduling_class').alias('task_scheduling_class'))

training_data_sink_ddl = """
CREATE TABLE training_data_sink (
    evicted BOOLEAN,
    task_user_name STRING,
    task_scheduling_class TINYINT,
    priority TINYINT,
    CPU_request FLOAT,
    memory_request FLOAT,
    disk_space_request FLOAT,
    different_machines_restriction BOOLEAN,
    platform_ID STRING,
    CPUs FLOAT,
    Memory FLOAT,
    job_user_name STRING,
    job_scheduling_class TINYINT,
    job_name STRING,
    logical_job_name STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'training_data_sink',
    'properties.bootstrap.servers' = 'localhost:9092',
    'format' = 'json'
)
"""
t_env.execute_sql(training_data_sink_ddl)

print(training_data.get_schema())
training_data.execute_insert('training_data_sink').wait()