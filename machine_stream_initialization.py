import json
import multiprocessing
import utils
import pandas
import pathlib
from time import sleep
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def stream_events(topic: str, df: pandas.DataFrame, speedup: float):
    previous_time_stamp = 0
    for index, row in df.iterrows():
        current_time_stamp = row['event_time']
        delay = (current_time_stamp - previous_time_stamp) / speedup
        previous_time_stamp = current_time_stamp
        sleep(delay)

        message = row.dropna().to_dict()
        producer.send(topic, message)

def stream_folder_data(topic_directory_path: pathlib.Path, speedup=1000):
    topic_directory_content = sorted([pathlib.Path(f) for f in topic_directory_path.iterdir()])
    for file in topic_directory_content:
        try:
            column_names = utils.get_column_names(topic_directory_path)
            topic_data_block = utils.load_data(file, column_names)
            if topic_data_block.empty:
                print(f"No data in {file}, skipping.")
                continue
            stream_events(topic_directory_path.name, topic_data_block, speedup)
        except Exception as e:
            print(f"Error processing {file}: {e}")

if __name__ == '__main__':
    stream_folder_data(pathlib.Path('/home/szsze/DataSets/clusterdata-2011-2/machine_events/'))


