import gzip
import pandas
import pathlib

def load_data(file_path: pathlib.Path) -> pandas.DataFrame:
    column_names = get_column_names(file_path.parent)
    with gzip.open(file_path, 'rt') as f:
        df = pandas.read_csv(f, names=column_names)
    return df

def save_data(data_frame: pandas.DataFrame, output_path: pathlib.Path):
    output_path.parent.mkdir(parents=True, exist_ok=True)
    data_frame.to_csv(output_path, index=False, header=False, compression='gzip')

def get_column_names(topic_directory_path : pathlib.Path):
    schema_path = topic_directory_path.parent / 'schema.csv'
    schema = pandas.read_csv(schema_path, delimiter=',')
    topic_schema = schema[schema['file pattern'].str.contains(topic_directory_path.name.removesuffix('_initialization'))]
    column_name_list = topic_schema['content'].tolist()
    return column_name_list