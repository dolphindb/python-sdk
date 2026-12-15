from typing import Any, Dict, List, Optional, Union
from enum import Enum


class SubscribeState(Enum):
    Connected = 0
    Disconnected = 1
    Resubscribing = 2
    ResubscribeFailed = 3


class Level(Enum):
    DEBUG: "Level"
    INFO: "Level"
    WARNING: "Level"
    ERROR: "Level"


class LogMessage:
    level: Level
    log: str


class Sink:
    name: str
    def __init__(self, name: str): ...
    def handle(self, msg: LogMessage): ...
    def flush(self): ...


class Logger:
    min_level: Level
    def enable_stdout_sink(self) -> None: ...
    def disable_stdout_sink(self) -> None: ...
    def enable_file_sink(self, path: str) -> None: ...
    def disable_file_sink(self) -> None: ...
    def add_sink(self, sink: Sink) -> None: ...
    def remove_sink(self, name: str) -> None: ...
    def list_sinks(self) -> List[Sink]: ...


default_logger: Logger


class sessionimpl:
    msg_logger: Logger

    def run(self, script: str, *args: Any, clearMemory=None, pickleTableToList=None,
            priority=None, parallelism=None, disableDecimal=None, withTableSchema=None,
            arrayVectorToColumns: Union[bool, Dict[str, int]] = False,
            compress: Optional[bool] = None) -> Any: ...
    def exec(self, script: str, *, clearMemory=None, pickleTableToList=None,
             priority=None, parallelism=None, disableDecimal=None, withTableSchema=None,
             arrayVectorToColumns: Union[bool, Dict[str, int]] = False,
             compress: Optional[bool] = None) -> Any: ...
    def call(self, script: str, *args: Any, clearMemory=None, pickleTableToList=None,
             priority=None, parallelism=None, disableDecimal=None, withTableSchema=None,
             arrayVectorToColumns: Union[bool, Dict[str, int]] = False,
             compress: Optional[bool] = None) -> Any: ...


def dump(obj: Any, file, *, types=None) -> None: ...
def load(file) -> Any: ...
def dumps(obj: Any, *, types=None) -> bytes: ...
def loads(data: bytes) -> Any: ...
def setArrowUploadType(table: Any, ddb_type: Any) -> Any: ...
