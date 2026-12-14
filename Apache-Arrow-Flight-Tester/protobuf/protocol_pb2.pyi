from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class TableMetadata(_message.Message):
    __slots__ = ("name", "query_schema", "column_metadata")
    class ColumnMetadata(_message.Message):
        __slots__ = ("absolute_error_bound", "relative_error_bound", "generated_column_expr")
        ABSOLUTE_ERROR_BOUND_FIELD_NUMBER: _ClassVar[int]
        RELATIVE_ERROR_BOUND_FIELD_NUMBER: _ClassVar[int]
        GENERATED_COLUMN_EXPR_FIELD_NUMBER: _ClassVar[int]
        absolute_error_bound: float
        relative_error_bound: float
        generated_column_expr: bytes
        def __init__(self, absolute_error_bound: _Optional[float] = ..., relative_error_bound: _Optional[float] = ..., generated_column_expr: _Optional[bytes] = ...) -> None: ...
    NAME_FIELD_NUMBER: _ClassVar[int]
    QUERY_SCHEMA_FIELD_NUMBER: _ClassVar[int]
    COLUMN_METADATA_FIELD_NUMBER: _ClassVar[int]
    name: str
    query_schema: bytes
    column_metadata: _containers.RepeatedCompositeFieldContainer[TableMetadata.ColumnMetadata]
    def __init__(self, name: _Optional[str] = ..., query_schema: _Optional[bytes] = ..., column_metadata: _Optional[_Iterable[_Union[TableMetadata.ColumnMetadata, _Mapping]]] = ...) -> None: ...

class Configuration(_message.Message):
    __slots__ = ("ingested_reserved_memory_in_bytes", "buffer_size_threshold_in_bytes", "transfer_batch_size_in_bytes", "segment_size_threshold_in_bytes", "wal_enabled", "optimize_target_file_size_in_bytes", "vacuum_retention_period_in_seconds")
    INGESTED_RESERVED_MEMORY_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    BUFFER_SIZE_THRESHOLD_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    TRANSFER_BATCH_SIZE_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    SEGMENT_SIZE_THRESHOLD_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    WAL_ENABLED_FIELD_NUMBER: _ClassVar[int]
    OPTIMIZE_TARGET_FILE_SIZE_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    VACUUM_RETENTION_PERIOD_IN_SECONDS_FIELD_NUMBER: _ClassVar[int]
    ingested_reserved_memory_in_bytes: int
    buffer_size_threshold_in_bytes: int
    transfer_batch_size_in_bytes: int
    segment_size_threshold_in_bytes: int
    wal_enabled: bool
    optimize_target_file_size_in_bytes: int
    vacuum_retention_period_in_seconds: int
    def __init__(self, ingested_reserved_memory_in_bytes: _Optional[int] = ..., buffer_size_threshold_in_bytes: _Optional[int] = ..., transfer_batch_size_in_bytes: _Optional[int] = ..., segment_size_threshold_in_bytes: _Optional[int] = ..., wal_enabled: _Optional[bool] = ..., optimize_target_file_size_in_bytes: _Optional[int] = ..., vacuum_retention_period_in_seconds: _Optional[int] = ...) -> None: ...

class UpdateConfiguration(_message.Message):
    __slots__ = ("setting", "new_value")
    class Setting(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        INGESTED_RESERVED_MEMORY_IN_BYTES: _ClassVar[UpdateConfiguration.Setting]
        BUFFER_SIZE_THRESHOLD_IN_BYTES: _ClassVar[UpdateConfiguration.Setting]
        TRANSFER_BATCH_SIZE_IN_BYTES: _ClassVar[UpdateConfiguration.Setting]
        SEGMENT_SIZE_THRESHOLD_IN_BYTES: _ClassVar[UpdateConfiguration.Setting]
        OPTIMIZE_TARGET_FILE_SIZE_IN_BYTES: _ClassVar[UpdateConfiguration.Setting]
        VACUUM_RETENTION_PERIOD_IN_SECONDS: _ClassVar[UpdateConfiguration.Setting]
    INGESTED_RESERVED_MEMORY_IN_BYTES: UpdateConfiguration.Setting
    BUFFER_SIZE_THRESHOLD_IN_BYTES: UpdateConfiguration.Setting
    TRANSFER_BATCH_SIZE_IN_BYTES: UpdateConfiguration.Setting
    SEGMENT_SIZE_THRESHOLD_IN_BYTES: UpdateConfiguration.Setting
    OPTIMIZE_TARGET_FILE_SIZE_IN_BYTES: UpdateConfiguration.Setting
    VACUUM_RETENTION_PERIOD_IN_SECONDS: UpdateConfiguration.Setting
    SETTING_FIELD_NUMBER: _ClassVar[int]
    NEW_VALUE_FIELD_NUMBER: _ClassVar[int]
    setting: UpdateConfiguration.Setting
    new_value: int
    def __init__(self, setting: _Optional[_Union[UpdateConfiguration.Setting, str]] = ..., new_value: _Optional[int] = ...) -> None: ...

class NodeMetadata(_message.Message):
    __slots__ = ("url", "mode")
    URL_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    url: str
    mode: str
    def __init__(self, url: _Optional[str] = ..., mode: _Optional[str] = ...) -> None: ...

class ClusterNodes(_message.Message):
    __slots__ = ("nodes",)
    NODES_FIELD_NUMBER: _ClassVar[int]
    nodes: _containers.RepeatedCompositeFieldContainer[NodeMetadata]
    def __init__(self, nodes: _Optional[_Iterable[_Union[NodeMetadata, _Mapping]]] = ...) -> None: ...

class NodeMetrics(_message.Message):
    __slots__ = ("cpu_usage_percentage", "cpu_count", "used_memory_in_bytes", "total_memory_in_bytes", "used_disk_space_in_bytes", "total_disk_space_in_bytes", "ingested_used_memory_in_bytes", "ingested_reserved_memory_in_bytes")
    CPU_USAGE_PERCENTAGE_FIELD_NUMBER: _ClassVar[int]
    CPU_COUNT_FIELD_NUMBER: _ClassVar[int]
    USED_MEMORY_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    TOTAL_MEMORY_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    USED_DISK_SPACE_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    TOTAL_DISK_SPACE_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    INGESTED_USED_MEMORY_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    INGESTED_RESERVED_MEMORY_IN_BYTES_FIELD_NUMBER: _ClassVar[int]
    cpu_usage_percentage: float
    cpu_count: int
    used_memory_in_bytes: int
    total_memory_in_bytes: int
    used_disk_space_in_bytes: int
    total_disk_space_in_bytes: int
    ingested_used_memory_in_bytes: int
    ingested_reserved_memory_in_bytes: int
    def __init__(self, cpu_usage_percentage: _Optional[float] = ..., cpu_count: _Optional[int] = ..., used_memory_in_bytes: _Optional[int] = ..., total_memory_in_bytes: _Optional[int] = ..., used_disk_space_in_bytes: _Optional[int] = ..., total_disk_space_in_bytes: _Optional[int] = ..., ingested_used_memory_in_bytes: _Optional[int] = ..., ingested_reserved_memory_in_bytes: _Optional[int] = ...) -> None: ...
