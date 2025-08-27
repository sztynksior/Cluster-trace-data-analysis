import pathlib
import utils

def separate_initialization_data(topic: str):
    topic_directory = pathlib.Path('/home/szsze/DataSets/clusterdata-2011-2/') / topic
    topic_first_data_block_path = sorted([pathlib.Path(f) for f in topic_directory.iterdir()])[0]
    column_names = utils.get_column_names(topic_directory)
    topic_data_block = utils.load_data(topic_first_data_block_path, column_names)

    initialization_data = topic_data_block[topic_data_block['time'] == 0]
    trace_data = topic_data_block[topic_data_block['time'] > 0]

    name = topic_first_data_block_path.name
    trace_output_path = pathlib.Path('/home/szsze/DataSets/clusterdata-2011-2-modified/') / topic / name
    initialization_output_path = pathlib.Path('/home/szsze/DataSets/clusterdata-2011-2-modified/') / (topic + '_initialization') / name
    utils.save_data(trace_data, trace_output_path)
    utils.save_data(initialization_data, initialization_output_path)

if __name__ == '__main__':
    topics = ['machine_events', 'task_events', 'job_events']
    for topic in topics:
        separate_initialization_data(topic)