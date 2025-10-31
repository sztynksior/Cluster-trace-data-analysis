import json
import utils
import pandas
import pathlib
from time import sleep
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def stream_events(topic: str, df: pandas.DataFrame):
    for index, row in df.iterrows():
        current_time_stamp = row['event_time']

        message = row.dropna().to_dict()
        producer.send(topic, message)

def stream_folder_data(topic_directory_path: pathlib.Path):
    topic_directory_content = sorted([pathlib.Path(f) for f in topic_directory_path.iterdir()])
    for file in topic_directory_content:
        try:
            topic_data_block = utils.load_data(file)
            if topic_data_block.empty:
                print(f"No data in {file}, skipping.")
                continue
            stream_events(topic_directory_path.name, topic_data_block)
        except Exception as e:
            print(f"Error processing {file}: {e}")

if __name__ == '__main__':
    initialization_data_paths = [pathlib.Path('/home/szsze/DataSets/clusterdata-2011-2-modified/job_events_initialization/'),
                                  pathlib.Path('/home/szsze/DataSets/clusterdata-2011-2-modified/machine_events_initialization/')]

    for path in initialization_data_paths:
        stream_folder_data(path)

    print('finished!')