"""Script for analyzing how ModelarDB stores different data sets."""

import os
import sys
import sqlite3
import tempfile
from dataclasses import dataclass
from collections import Counter

import pyarrow
from pyarrow import parquet
from pyarrow import Table


# Must match the configuration used by writer_properties() in modelardb_compression.
@dataclass
class Configuration:
    data_folder: str
    time_series_table_name: str
    compression: str = "ZSTD"
    write_statistics: bool = True

    def time_series_table_path(self) -> str:
        return (
            self.data_folder + os.sep + "tables" + os.sep + self.time_series_table_name
        )


def list_and_process_files(configuration: Configuration, results: sqlite3.Connection):
    result_id = 1
    top = configuration.time_series_table_path()
    for dirpath, _dirnames, filenames in os.walk(top):
        for filename in filenames:
            if not filename.endswith(".parquet"):
                continue

            file_path = os.path.join(dirpath, filename)
            measure_file_and_its_columns(configuration, file_path, result_id, results)
            result_id += 1


def measure_file_and_its_columns(
    configuration: Configuration, file_path: str, result_id, results: sqlite3.Connection
):
    table = parquet.read_table(file_path)

    rust_size_in_bytes = os.path.getsize(file_path)
    python_size_in_bytes = write_table(configuration, table)

    python_size_in_bytes_per_column = Counter()
    for field in table.schema:
        column = table.column(field.name)
        column_schema = pyarrow.schema(pyarrow.struct([field]))
        column_table = Table.from_arrays([column], schema=column_schema)
        python_size_in_bytes_per_column[field.name] = write_table(
            configuration, column_table
        )

    _ = results.execute(
        f"INSERT INTO file VALUES({rust_size_in_bytes}, {python_size_in_bytes})"
    )
    for column_index, (column_name, python_size_in_bytes) in enumerate(
        python_size_in_bytes_per_column.items()
    ):
        _ = results.execute(
            "INSERT INTO file_column VALUES(?, ?, ?)",
            (column_index, column_name, python_size_in_bytes),
        )


def write_table(configuration: Configuration, table: Table) -> int:
    # Dictionary encoding is only used for strings and the other encodings depend on the data type.
    column_encoding = {}
    use_dictionary = []
    for field in table.schema:
        if pyarrow.types.is_timestamp(field.type):
            column_encoding[field.name] = "DELTA_BINARY_PACKED"
        elif pyarrow.types.is_floating(field.type):
            column_encoding[field.name] = "BYTE_STREAM_SPLIT"
        elif (
            pyarrow.types.is_string(field.type)
            or pyarrow.types.is_large_string(field.type)
            or pyarrow.types.is_string_view(field.type)
        ):
            use_dictionary.append(field.name)

    with tempfile.NamedTemporaryFile() as temp_file_path:
        parquet.write_table(
            table,
            temp_file_path.name,
            column_encoding=column_encoding,
            compression=configuration.compression,
            use_dictionary=use_dictionary,
            write_statistics=configuration.write_statistics,
        )
        return os.path.getsize(temp_file_path.name)


def print_results(results: sqlite3.Connection):
    rust_size_in_bytes = execute_and_return_value(
        f"SELECT SUM(rust_size_in_bytes) FROM file", results
    )
    python_size_in_bytes = execute_and_return_value(
        f"SELECT SUM(python_size_in_bytes) FROM file", results
    )
    python_size_in_bytes_per_column = execute_and_return_value(
        f"SELECT column_name, SUM(python_size_in_bytes) FROM file_column GROUP BY column_index ORDER BY column_index",
        results,
    )

    print_total_size_in_bytes(
        rust_size_in_bytes,
        python_size_in_bytes,
        python_size_in_bytes_per_column,
    )


def execute_and_return_value(query: str, results: sqlite3.Connection):
    cursor = results.execute(query)
    values = cursor.fetchall()
    cursor.close()

    if len(values) == 1 and len(values[0]) == 1:
        return values[0][0]
    elif len(values) > 1 and len(values[0]) == 1:
        return list(map(lambda value: value[0], values))
    else:
        return dict(values)


def print_total_size_in_bytes(
    rust_size_in_bytes: int,
    python_size_in_bytes: int,
    python_size_in_bytes_per_column: dict[str, int],
):
    summed_size_in_bytes = 0
    for column, size in python_size_in_bytes_per_column.items():
        print(f"- {column:<25} {bytes_to_mib(size):>10} MiB")
        summed_size_in_bytes += size

    print("------------------------------------------")
    print(f"- Summed Size {bytes_to_mib(summed_size_in_bytes):>24} MiB")
    print(f"- Python Size {bytes_to_mib(python_size_in_bytes):>24} MiB")
    print(f"- Rust Size {bytes_to_mib(rust_size_in_bytes):>26} MiB")
    print()


def bytes_to_mib(size_in_bytes: int) -> float:
    return round(size_in_bytes / 1024 / 1024, 2)


def main():
    if len(sys.argv) != 3:
        print(f"python3 {__file__} data_folder time_series_table_name")
        return

    # All results are stored in SQLite to simplify aggregating them.
    results: sqlite3.Connection = sqlite3.connect(":memory:")
    _ = results.execute(
        """CREATE TABLE file(rust_size_in_bytes INTEGER, python_size_in_bytes INTEGER) STRICT"""
    )
    _ = results.execute(
        """CREATE TABLE file_column(column_index INTEGER, column_name TEXT, python_size_in_bytes INTEGER) STRICT"""
    )
    results.commit()

    configuration = Configuration(sys.argv[1], sys.argv[2])
    list_and_process_files(configuration, results)
    print_results(results)


if __name__ == "__main__":
    main()
