from environment_setup import t_env, col

machine_events_initialization_ddl = """
CREATE TABLE machine_events_initialization (
    event_time BIGINT,
    event_time_ltz AS TO_TIMESTAMP_LTZ(event_time / 1000, 3),
    WATERMARK FOR event_time_ltz AS event_time_ltz - INTERVAL '0.001' SECOND,
    machine_ID BIGINT,
    event_type TINYINT,
    platform_ID STRING,
    CPUs FLOAT,
    Memory FLOAT
) WITH (
    'connector' = 'kafka',
    'topic' = 'machine_events_initialization',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'my_consumer_group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
)
"""

machine_events_ddl = """
CREATE TABLE machine_events (
    event_time BIGINT,
    event_time_ltz AS TO_TIMESTAMP_LTZ(event_time / 1000, 3),
    WATERMARK FOR event_time_ltz AS event_time_ltz - INTERVAL '0.001' SECOND,
    machine_ID BIGINT,
    event_type TINYINT,
    platform_ID STRING,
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

t_env.execute_sql(machine_events_initialization_ddl)
t_env.execute_sql(machine_events_ddl)

machine_events_initialization = t_env.from_path('machine_events_initialization') \
    .where(col('event_type') != 1).drop_columns(col('event_type'))

machine_events = t_env.from_path('machine_events') \
    .where(col('event_type') != 1).drop_columns(col('event_type'))

machine_events_final = machine_events_initialization \
    .union_all(machine_events)