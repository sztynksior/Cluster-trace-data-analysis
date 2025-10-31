from pyflink.table import EnvironmentSettings, TableEnvironment, DataTypes
from pyflink.table.expressions import col
from pyflink.common import Row, Configuration
from pyflink.table.udf import udf

conf = Configuration()
conf.set_float("taskmanager.network.memory.fraction", 0.3)
conf.set_string("taskmanager.network.memory.min", "1gb")
conf.set_string("taskmanager.network.memory.max", "1gb")

settings = EnvironmentSettings.new_instance() \
    .in_streaming_mode() \
    .with_configuration(conf) \
    .build()
t_env = TableEnvironment.create(settings)
t_env.get_config().set(
    "pipeline.jars",
    "file:///home/szsze/task_eviction_prediction/jars/flink-sql-connector-kafka-4.0.0-2.0.jar;" \
    "file:///home/szsze/task_eviction_prediction/jars/flink-json-2.0.0.jar"
)

machine_events_ddl = """
CREATE TABLE machine_events (
    event_time BIGINT,
    machine_id BIGINT,
    event_type TINYINT,
    platform_id STRING,
    CPUs FLOAT,
    Memory FLOAT
) WITH (
    'connector' = 'kafka',
    'topic' = 'machine_events',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'my_consumer_group',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
)
"""

task_events_ddl = """
CREATE TABLE task_events (
    event_time BIGINT,
    missing_info BIGINT,
    job_id BIGINT,
    task_index BIGINT,
    machine_id BIGINT,
    event_type TINYINT,
    user_name STRING,
    scheduling_class TINYINT,
    priority TINYINT,
    cpu_request FLOAT,
    mem_request FLOAT,
    disk_request FLOAT,
    diff_machine BOOLEAN
) WITH (
    'connector' = 'kafka',
    'topic' = 'task_events',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'my_consumer_group',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
)
"""

job_events_ddl = """
CREATE TABLE job_events (
    event_time BIGINT,
    missing_info BIGINT,
    job_id BIGINT,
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
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
)
"""

t_env.execute_sql(machine_events_ddl)
t_env.execute_sql(task_events_ddl)
t_env.execute_sql(job_events_ddl)

scheduled_tasks = t_env.from_path('task_events') \
    .group_by(col('job_id'), col('task_index')).select(
        col('job_id'), col('task_index'), col('machine_id').last_value.alias('machine_id'),
        col('priority').last_value.alias('priority'), 
        col('cpu_request').last_value.alias('cpu_request'), 
        col('mem_request').last_value.alias('mem_request'), 
        col('disk_request').last_value.alias('disk_request'),
        col('diff_machine').last_value.alias('diff_machine')
    )

def is_evicted(row: Row) -> Row:
    return Row(row.job_id, row.task_index, row.event_type == 2)

is_evicted = udf(is_evicted, result_type=DataTypes.ROW([
        DataTypes.FIELD("evicted_task_job_id", DataTypes.BIGINT()),
        DataTypes.FIELD("evicted_task_index", DataTypes.BIGINT()),
        DataTypes.FIELD("evicted", DataTypes.BOOLEAN())
    ]))

evicted_tasks = t_env.from_path('task_events').where(
    (col('event_type') == 2) |
    (col('event_type') == 3) |
    (col('event_type') == 4) |
    (col('event_type') == 5) |
    (col('event_type') == 6)
    ).map(is_evicted)

scheduled_tasks = evicted_tasks.join(scheduled_tasks) \
    .where(
        (col('evicted_task_job_id') == col('job_id')) & 
        (col('evicted_task_index') == col('task_index'))
    ).drop_columns(col('evicted_task_job_id'), col('evicted_task_index'))

print(scheduled_tasks.get_schema())
scheduled_tasks.where((col('job_id') == 515042969) & (col('task_index') == 20)) \
    .execute().print()

jobs = t_env.from_path('job_events').filter(col('event_type') == 1).group_by(col('job_id')) \
    .select(
        col('job_id').alias('id'), col('user_name').last_value.alias('user_name'), 
        col('scheduling_class').last_value.alias('scheduling_class'),
        col('job_name').last_value.alias('job_name'), 
        col('logical_job_name').last_value.alias('logical_job_name')
    )

training_table = jobs.join(scheduled_tasks).where(col('id') == col('job_id')).drop_columns(
        col('id'), col('job_id'), col('task_index')
    )

machines = t_env.from_path('machine_events').where(col('event_type') != 1) \
    .group_by(col('machine_id')).select(
        col('machine_id').alias('id'), col('platform_id').last_value.alias('platform_id'), 
        col('CPUs').last_value.alias('CPUs'), col('Memory').last_value.alias('Memory'),
    )

training_table = training_table.join(machines).where(col('machine_id') == col('id')) \
    .drop_columns(col('machine_id'), col('id'))