import time
import json
import numpy
from pathlib import Path
from utils import load_data
from queue import Queue
from kafka import KafkaProducer
import pandas

start = time.time()

class DataBlock:
    def __init__(self, path: Path):
        self.__dataframe = load_data(path)
        self.__nexteventindex = 0
        self.exhausted = len(self.__dataframe) == 0

    def get_next_event_time(self):
        if self.exhausted:
            return numpy.inf
        return self.__dataframe.at[self.__nexteventindex, 'time']

    def take_next_event(self):
        event = None
        if not self.exhausted:
            event = self.__dataframe.iloc[self.__nexteventindex].dropna().to_dict()
            self.__nexteventindex += 1
        if self.__nexteventindex >= len(self.__dataframe):
            self.exhausted = True
        return event

class Topic:
    def __init__(self, path: Path):
        self.name = path.name
        self.__datablock_queue = Queue()
        for datapath in sorted(path.iterdir()):
            self.__datablock_queue.put(datapath)
        self.streamingblock = DataBlock(self.__datablock_queue.get())
    
    def take_next_event(self):
        event = self.streamingblock.take_next_event()
        if self.streamingblock.exhausted and not self.__datablock_queue.empty():
            self.streamingblock = DataBlock(self.__datablock_queue.get())
        return event

class Streamer:
    def __init__(self, host, databasepath, topicskipsuffix, delay):
        self.__producer = KafkaProducer(bootstrap_servers=host, value_serializer=lambda v: json.dumps(v).encode('utf-8'))
        self.__delay = delay
        self.__topic_list = [
            Topic(topicpath)
            for topicpath in databasepath.iterdir()
            if topicpath.is_dir() and not topicpath.name.endswith(topicskipsuffix)
        ]

    def stream_events(self):
        nexteventtime_pertopic = numpy.array(
            [topic.streamingblock.get_next_event_time() for topic in self.__topic_list]
        )
        while any(not topic.streamingblock.exhausted for topic in self.__topic_list):
            streaming_topic_index = nexteventtime_pertopic.argmin()
            streaming_topic = self.__topic_list[streaming_topic_index]
            message = streaming_topic.take_next_event()
            self.__producer.send(streaming_topic.name, message)

            nexteventtime_pertopic[streaming_topic_index] = streaming_topic.streamingblock.get_next_event_time()
            time.sleep(self.__delay)

if __name__ == "__main__":
    databasepath = Path('/home/szsze/DataSets/clusterdata-2011-2-modified/')
    topicskipsuffix = '_initialization'
    delay = 0.0

    streamer = Streamer('localhost:9092', databasepath, topicskipsuffix, delay)
    streamer.stream_events()