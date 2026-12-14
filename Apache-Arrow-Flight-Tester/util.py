import time
from random import randrange, choice
from typing import Literal

import pyarrow
from datafusion import col, lit
from protobuf import protocol_pb2
from pyarrow._flight import Ticket

from server import ModelarDBServerFlightClient


def create_record_batch(num_rows: int) -> pyarrow.RecordBatch:
    """
    Create a record batch with num_rows rows of randomly generated data for the columns in the wind turbine table
    that are not generated.
    """
    schema = get_wind_turbine_schema()

    timestamp = [round(time.time() * 1000000) + (i * 1000000) for i in range(num_rows)]
    power_output = [float(randrange(0, 30)) for _ in range(num_rows)]
    wind_speed = [float(randrange(50, 100)) for _ in range(num_rows)]
    temperature = [float(randrange(0, 40)) for _ in range(num_rows)]

    location = [choice(["aalborg", "aalborg", "aalborg", "aarhus", "aarhus", "nibe", "odense"]) for _ in
                range(num_rows)]
    install_year = [choice(["2023", "2024", "2025", "2026", "2026"]) for _ in range(num_rows)]
    model = [choice(["w72", "w73", "w73", "w74", "w75", "w75"]) for _ in range(num_rows)]

    return pyarrow.RecordBatch.from_arrays(
        [
            timestamp,
            power_output,
            wind_speed,
            temperature,
            location,
            install_year,
            model,
        ],
        schema=schema,
    )


def get_wind_turbine_schema() -> pyarrow.Schema:
    """Return the schema of the columns in the wind turbine table that are not generated."""
    return pyarrow.schema([
        ("timestamp", pyarrow.timestamp("us")),
        ("power_output", pyarrow.float32()),
        ("wind_speed", pyarrow.float32()),
        ("temperature", pyarrow.float32()),
        ("location", pyarrow.string_view()),
        ("install_year", pyarrow.string_view()),
        ("model", pyarrow.string_view()),
    ])


def create_test_tables(server_client: ModelarDBServerFlightClient) -> None:
    """
    Create two tables using CREATE TABLE, print the current tables to ensure the created tables are included, and
    print the schema to ensure the tables are created correctly.
    """
    print("Creating test tables...")

    server_client.create_table(
        "test_table",
        [("values", "REAL"), ("metadata", "VARCHAR"), ("description", "VARCHAR")],
    )
    server_client.create_table(
        "test_wind_turbine_table",
        [
            ("timestamp", "TIMESTAMP"),
            ("power_output", "REAL"),
            ("wind_speed", "REAL ERROR BOUND 5"),
            ("temperature", "REAL ERROR BOUND 10%"),
            ("location", "TEXT"),
            ("install_year", "TEXT"),
            ("model", "TEXT"),
            ("temperature_fahrenheit", "REAL AS (temperature * 1.8 + 32)"),
        ],
    )

    print("\nCurrent tables:")
    for table_name in server_client.list_table_names():
        print(f"{table_name}:")
        print(f"{server_client.get_schema(table_name)}\n")


def create_test_tables_from_metadata(server_client: ModelarDBServerFlightClient) -> None:
    """
    Create two tables using the CreateTable action, print the current tables to ensure the created tables are
    included, and print the schema to ensure the tables are created correctly.
    """
    print("Creating test tables from metadata...")

    test_table_schema = pyarrow.schema([
        ("values", pyarrow.float32()),
        ("metadata", pyarrow.string_view()),
        ("description", pyarrow.string_view()),
    ])

    lossless = protocol_pb2.TableMetadata.ColumnMetadata()
    server_client.create_table_from_metadata("test_table", test_table_schema,
                                             [lossless for _ in range(len(test_table_schema))])

    wind_turbine_query_schema = get_wind_turbine_schema().append(
        pyarrow.field("temperature_fahrenheit", pyarrow.float32()))
    temperature_fahrenheit_expr = col("temperature") * lit(1.8) + lit(32)

    wind_turbine_column_metadata = [
        lossless,
        lossless,
        protocol_pb2.TableMetadata.ColumnMetadata(absolute_error_bound=5),
        protocol_pb2.TableMetadata.ColumnMetadata(relative_error_bound=10),
        lossless,
        lossless,
        lossless,
        protocol_pb2.TableMetadata.ColumnMetadata(generated_column_expr=temperature_fahrenheit_expr.to_bytes()),
    ]
    server_client.create_table_from_metadata("test_wind_turbine_table", wind_turbine_query_schema,
                                             wind_turbine_column_metadata)

    print("\nCurrent tables:")
    for table_name in server_client.list_table_names():
        print(f"{table_name}:")
        print(f"{server_client.get_schema(table_name)}\n")


def ingest_into_server_and_query_table(server_client: ModelarDBServerFlightClient, table_name: str,
                                       num_rows: int) -> None:
    """
    Ingest num_rows rows into the table, flush the memory of the server, and query the first five rows of the table.
    """
    record_batch = create_record_batch(num_rows)

    print(f"Ingesting data into {table_name}...\n")
    server_client.do_put(table_name, record_batch)

    print("Flushing memory of the node...\n")
    server_client.do_action("FlushMemory", b"")

    print(f"First five rows of {table_name}:")
    server_client.do_get(Ticket(f"SELECT * FROM {table_name} LIMIT 5"))


def clean_up_tables(server_client: ModelarDBServerFlightClient, tables: list[str],
                    operation: Literal["drop", "truncate"]) -> None:
    """
    Clean up the given tables by either dropping them or truncating them. If no tables are given, all tables
    are dropped or truncated.
    """
    if len(tables) == 0:
        tables = server_client.list_table_names()

    print(f"Cleaning up {', '.join(tables)} using {operation}...")

    if operation == "drop":
        server_client.drop_tables(tables)
    else:
        server_client.truncate_tables(tables)
