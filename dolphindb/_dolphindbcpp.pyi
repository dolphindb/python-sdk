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


class AuthenticationError(RuntimeError): ...


class _AuthState:
    @staticmethod
    def create_ticket(ticket: str) -> "_AuthState": ...
    @staticmethod
    def create_oauth(
        access_token: str,
        token_type: str,
        expires_in: int,
        token_provider: Optional[Any] = None,
        refresh_margin_seconds: int = 60,
    ) -> "_AuthState": ...


class dbConnectionPoolImpl:
    def __init__(
        self,
        hostName: str,
        port: int,
        threadNum: int,
        userId: str,
        password: str,
        loadBalance: bool,
        highAvailability: bool,
        compress: bool,
        reConnect: bool,
        parser: int,
        protocol: int,
        show_output: bool,
        sqlStd: int,
        tryReconnectNums: int,
        usePublicName: bool,
        netTimeout: int = 3000,
        auth: Optional[_AuthState] = None,
        enableSSL: bool = False,
    ) -> None: ...
    def run(
        self,
        script: str,
        taskId: int,
        *args: Any,
        clearMemory: Any = None,
        pickleTableToList: Any = None,
        priority: Any = None,
        parallelism: Any = None,
        disableDecimal: Any = None,
        compress: Optional[bool] = None,
    ) -> None: ...
    def isFinished(self, taskId: int) -> bool: ...
    def getData(self, taskId: int) -> Any: ...
    def shutDown(self, abort_in_flight: bool = False) -> None: ...
    def isWorkerThread(self) -> bool: ...
    def isInCallback(self) -> bool: ...
    def getSessionId(self) -> List[str]: ...


class sessionimpl:
    msg_logger: Logger

    def connect(
        self,
        config: Dict[str, Any],
        auth: Optional[_AuthState] = None,
        connect_gen: Optional[int] = None,
    ) -> bool: ...
    def capture_connect_generation(self) -> int: ...
    @property
    def is_closed(self) -> bool: ...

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
