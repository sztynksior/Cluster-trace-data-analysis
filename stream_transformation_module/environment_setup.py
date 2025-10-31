from pyflink.table import EnvironmentSettings, TableEnvironment, DataTypes
from pyflink.table.expressions import col
from pyflink.common import Row, Configuration
from pyflink.table.udf import udf

conf = Configuration()
conf.set_float("taskmanager.network.memory.fraction", 0.3)
conf.set_string("taskmanager.network.memory.min", "2gb")
conf.set_string("taskmanager.network.memory.max", "2gb")
conf.set_string("taskmanager.memory.managed.size", "1gb")
conf.set_string("table.exec.resource.hash-agg.memory", "512m")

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