import glob
import os
import sys
from pathlib import Path

import pyarrow
from pyarrow import compute, flight, parquet

# The types that are ingested into modelardbd and the SQL types used for them in CREATE TABLE.
# https://datafusion.apache.org/user-guide/sql/data_types.html
SQL_TYPES = {
    pyarrow.timestamp("us"): "TIMESTAMP",
    pyarrow.bool_(): "BOOLEAN",
    pyarrow.int8(): "TINYINT",
    pyarrow.int16(): "SMALLINT",
    pyarrow.int32(): "INT",
    pyarrow.int64(): "BIGINT",
    pyarrow.float32(): "REAL",
    pyarrow.string_view(): "TEXT",
}


# Helper Functions.
def table_exists(flight_client, table_name):
    # modelardbd returns a single flight with the names of all tables as its path.
    flights = list(flight_client.list_flights())
    return bytes(table_name, "UTF-8") in flights[0].descriptor.path


def read_parquet_file_or_folder(path):
    arrow_table = parquet.read_table(path)

    # Ensure the schema only uses supported types.
    arrays = []
    fields = []

    for field in arrow_table.schema:
        if field.type in [pyarrow.timestamp("s"), pyarrow.timestamp("ms"),
                          pyarrow.timestamp("ns"), pyarrow.timestamp("us")]:
            # Ensure timestamps are timestamp[us] as others are not supported by modelardbd.
            data_type = pyarrow.timestamp("us")
        elif field.type in [pyarrow.float16(), pyarrow.float32(), pyarrow.float64()]:
            # Ensure floats are float32 as error bounds are only supported for float32 by modelardbd.
            data_type = pyarrow.float32()
        elif field.type in [pyarrow.string(), pyarrow.large_string(), pyarrow.string_view()]:
            # Ensure strings are string_view as modelardbd uses string_view for TEXT.
            data_type = pyarrow.string_view()
        elif field.type in SQL_TYPES:
            data_type = field.type
        else:
            raise ValueError(f"The data type {field.type} is not supported.")

        arrays.append(compute.cast(arrow_table[field.name], data_type))
        fields.append(pyarrow.field(field.name, data_type))

    # Add the name of the read Parquet file as a column. Data sets often
    # contain time series from multiple sources stored in separate files.
    arrays.append(pyarrow.array([Path(path).stem] * arrow_table.num_rows,
                                type=pyarrow.string_view()))
    fields.append(pyarrow.field("file_name", pyarrow.string_view()))

    # Create a new table with the supported types.
    return pyarrow.Table.from_arrays(arrays, schema=pyarrow.schema(fields))


def create_table_sql(table_name, schema, maybe_error_bound):
    # Construct the CREATE TABLE string with column names quoted to also
    # support special characters in column names such as spaces and punctuation.
    columns = []
    for field in schema:
        column = f"`{field.name}` {SQL_TYPES[field.type]}"
        if field.type == pyarrow.float32() and maybe_error_bound:
            column += f" ERROR BOUND {maybe_error_bound}%"
        columns.append(column)

    return f"CREATE TABLE {table_name} ({', '.join(columns)})"


def create_table(flight_client, sql):
    ticket = flight.Ticket(str.encode(sql))
    result = flight_client.do_get(ticket)
    return list(result)


def do_put_arrow_table(flight_client, table_name, arrow_table):
    upload_descriptor = flight.FlightDescriptor.for_path(table_name)
    writer, _ = flight_client.do_put(upload_descriptor, arrow_table.schema)
    writer.write(arrow_table)
    writer.close()


# Main Function.
if __name__ == "__main__":
    if len(sys.argv) != 4 and len(sys.argv) != 5:
        print(
            f"usage: {sys.argv[0]} host table_name parquet_file_or_folder [relative_error_bound]"
        )
        sys.exit(1)

    flight_client = flight.FlightClient(f"grpc://{sys.argv[1]}")
    table_name = sys.argv[2]
    parquet_path = sys.argv[3]

    # An error bound of zero means lossless, which modelardbd only accepts without ERROR BOUND.
    maybe_error_bound = sys.argv[4] if len(sys.argv) == 5 and float(sys.argv[4]) != 0.0 else None

    if os.path.isdir(parquet_path):
        parquet_files = glob.glob(parquet_path + os.sep + "*.parquet")
        parquet_files.sort()  # Makes ingestion order more intuitive.
    elif os.path.isfile(parquet_path):
        parquet_files = [parquet_path]
    else:
        raise ValueError("parquet_file_or_folder is not a file or a folder")

    # Assumes all of the files in the folder uses the same schema.
    arrow_table = read_parquet_file_or_folder(parquet_files[0])
    if not table_exists(flight_client, table_name):
        sql = create_table_sql(table_name, arrow_table.schema, maybe_error_bound)
        create_table(flight_client, sql)

    for index, parquet_file in enumerate(parquet_files):
        print(f"- Processing {parquet_file} ({index + 1} of {len(parquet_files)})")
        arrow_table = read_parquet_file_or_folder(parquet_file)
        do_put_arrow_table(flight_client, table_name, arrow_table)

    # Flush the data to disk.
    action = flight.Action("FlushMemory", b"")
    result = flight_client.do_action(action)
    print(list(result))
