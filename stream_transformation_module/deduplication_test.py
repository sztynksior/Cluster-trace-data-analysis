from environment_setup import t_env, DataTypes

table = t_env.from_elements(
    [(1, 10), (1, 20), (2, 10), (2, 20), (3, 10)],
    DataTypes.ROW(
        [DataTypes.FIELD("id", DataTypes.INT()),
         DataTypes.FIELD("val", DataTypes.INT())]
    )
)

t_env.create_temporary_view("my_table", table)

filtered = t_env.sql_query("""
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (PARTITION BY window_start, window_end, id ORDER BY val DESC) AS row_num
        FROM TABLE (
            TUMBLE (
                TABLE my_table,
                DESCRIPTOR(val),
                INTERVAL '1' SECOND
            )
        )
    )
    WHERE row_num = 1
""")
t_env.create_temporary_view("filtered_table", filtered)

table = t_env.from_path("filtered_table")
print(table.get_schema())
table.execute().print()