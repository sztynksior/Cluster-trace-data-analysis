from environment_setup import t_env, col

t_env.execute_sql("""
    CREATE TABLE proc_time_test_A (
        idA BIGINT,
        proc_timeA AS PROCTIME()
    ) WITH (
        'connector' = 'datagen',
        'fields.idA.kind' = 'random',
        'fields.idA.min' = '1',
        'fields.idA.max' = '5',
        'rows-per-second' = '1'
    )
""")

t_env.execute_sql("""
    CREATE TABLE proc_time_test_B (
        idB BIGINT,
        proc_timeB AS PROCTIME()
    ) WITH (
        'connector' = 'datagen',
        'fields.idB.kind' = 'random',
        'fields.idB.min' = '1',
        'fields.idB.max' = '5',
        'rows-per-second' = '1'
    )
""")

tableA = t_env.from_path("proc_time_test_A")
tableB = t_env.from_path("proc_time_test_B")
t_env.create_temporary_view("table_proc_test", tableA.join(tableB).where((col("idA") == col("idB")) & (col("proc_timeA") >= col("proc_timeB"))))

joined = t_env.sql_query("SELECT *, PROCTIME() AS proc_time_join FROM table_proc_test")

t_env.create_temporary_view('joined', joined)

deduplicated = t_env.sql_query("""
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (PARTITION BY idA, proc_timeA ORDER BY proc_timeB DESC) AS row_num
        FROM TABLE (
            TUMBLE (
                TABLE joined,
                DESCRIPTOR(proc_time_join),
                INTERVAL '1' SECOND
            )
        )
    )
""").drop_columns(col('row_num'), col('window_start'), col('window_end'), col('window_time'))

t_env.execute_sql("""
    CREATE TABLE proc_time_test_sink (
        idA BIGINT,
        proc_timeA TIMESTAMP_LTZ(3),
        idB BIGINT,
        proc_timeB TIMESTAMP_LTZ(3),
        proc_time_join TIMESTAMP_LTZ(3)
    ) WITH (
        'connector' = 'print'
    )
""")
deduplicated.execute_insert('proc_time_test_sink').wait()