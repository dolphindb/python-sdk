import dataclasses
from abc import ABC, abstractmethod
from threading import Condition
from typing import final, overload
import weakref

import numpy as np
from pydantic import Field, model_validator
from pydantic.dataclasses import dataclass

from ._core import DolphinDBRuntime
from ._hints import Any, Callable, Dict, List, Optional, Union
from .config import AnnotatedTemplate, NDArrayAnnotated, organize_config, CustomBaseModel
from .settings import DDB_EPSILON
from .connection import DBConnection
from .utils import dispatcher

ddbcpp = DolphinDBRuntime()._ddbcpp


DEFAULT_ACTION_NAME = ""


class StreamDeserializer(object):
    """Deserializer stream blob in multistreamingtable reply.

    Args:
        sym2table : a dict object indicating the corresponding relationship between the unique identifiers of the tables and the table objects.
        conn : a DBConnection object. Defaults to None.
    """

    def __init__(
        self,
        sym2table: Dict[str, Union[List[str], str]],
        conn: DBConnection = None,
        *,
        session: DBConnection = None,
    ):
        """Constructor of streamDeserializer."""
        if session is not None:
            conn = session
        if not isinstance(conn, DBConnection) and conn is not None:
            raise TypeError("conn should be a DBConnection object.")
        if conn is not None:
            with conn._mutex:
                conn._check_in_block()
                self.cpp = ddbcpp.streamDeserializer(sym2table, conn.cpp)
        else:
            self.cpp = ddbcpp.streamDeserializer(sym2table, None)


SubscribeState = ddbcpp.SubscribeState

SubscribeCallback = Callable[
    ["SubscribeState", "SubscribeInfo", Optional[str]],
    Optional[bool],
]


@dataclass
class SubscribeInfo:
    host: str
    port: int
    table_name: str
    action_name: Optional[str] = DEFAULT_ACTION_NAME

    def __str__(self):
        return f"{self.host}/{self.port}/{self.table_name}/{self.action_name}"

    @classmethod
    def parse(cls, topic_str: str) -> "SubscribeInfo":
        parts = topic_str.split('/')
        assert len(parts) == 4
        host, port_str, table_name, action_name = parts
        port = int(port_str)
        return cls(host, port, table_name, action_name)

    @model_validator(mode="after")
    def check_action_name(self) -> "SubscribeInfo":
        if self.action_name is None:
            self.action_name = ""
        return self


@dataclasses.dataclass
class SubscribeStatus:
    """Local snapshot of one subscription's lifecycle state.

    Attributes:
        info : the subscription identity as originally passed to subscribe.
        state : current SubscribeState.
        last_error : text of the most recent disconnection or resubscription
            failure; empty/None while Connected.
        reconnect_attempts : number of failed resubscription attempts since the
            last successful (re)connection.
    """
    info: SubscribeInfo
    state: "SubscribeState"
    last_error: Optional[str] = None
    reconnect_attempts: int = 0


class StreamingClientConfig(CustomBaseModel):
    callback: Optional[SubscribeCallback] = None


class StreamDeserializerAnnotated(AnnotatedTemplate[StreamDeserializer], StreamDeserializer):
    base = StreamDeserializer


class SubscriptionConfig(CustomBaseModel):
    host: str
    port: int
    handler: Callable[[Any], None]
    table_name: str
    action_name: str = DEFAULT_ACTION_NAME
    offset: int = -1
    resub: bool = False
    filter: Union[str, NDArrayAnnotated, None] = None
    msg_as_table: bool = False
    batch_size: int = 0
    throttle: float = 1.0
    userid: str = ""
    password: str = ""
    stream_deserializer: Optional[StreamDeserializerAnnotated] = None
    backup_sites: Optional[List[str]] = Field(default_factory=list)
    resubscribe_interval: int = 100
    sub_once: bool = False

    @model_validator(mode="after")
    def throttle_check(self):
        if self.throttle <= DDB_EPSILON:
            raise ValueError("throttle must be greater than 0.")
        return self

    @model_validator(mode="after")
    def filter_check(self):
        if self.filter is None:
            self.filter = np.array([], dtype='int64')
        return self

    @model_validator(mode="after")
    def backup_sites_check(self):
        if self.backup_sites is None:
            self.backup_sites = []
        return self


class StreamingClient(ABC):
    _cpp: Any

    def __init__(self):
        self._cpp = None
        self._cleanup_condition = Condition()
        self._active_calls = 0
        self._cleanup_finalizer = None

    @staticmethod
    def _finalize_client(client_ref):
        client = client_ref()
        if client is not None:
            client._cleanup()

    def _set_cpp(self, cpp):
        self._cpp = cpp
        # A bound method would keep self alive through the finalizer registry.
        self._cleanup_finalizer = weakref.finalize(
            self, StreamingClient._finalize_client, weakref.ref(self)
        )

    def _call_cpp(self, method_name, *args, **kwargs):
        with self._cleanup_condition:
            cpp = self._cpp
            if cpp is None:
                raise RuntimeError("streaming client has been closed")
            self._active_calls += 1
        try:
            return getattr(cpp, method_name)(*args, **kwargs)
        finally:
            # Also clear this reference from any retained exception traceback
            # before allowing cleanup to destroy the native client.
            del cpp
            with self._cleanup_condition:
                self._active_calls -= 1
                if self._active_calls == 0:
                    self._cleanup_condition.notify_all()

    def _cleanup(self):
        with self._cleanup_condition:
            cpp = self._cpp
            if cpp is None:
                return
            self._cpp = None
            finalizer = self._cleanup_finalizer
            self._cleanup_finalizer = None
            if finalizer is not None:
                finalizer.detach()
            while self._active_calls:
                self._cleanup_condition.wait()
        # Native destruction joins callbacks, which must remain free to acquire
        # the GIL and reenter the wrapper without holding this object's lock.
        del cpp

    def __del__(self):
        self._cleanup()

    @abstractmethod
    def subscribe(self, *args, **kwargs): ...

    @final
    @overload
    def unsubscribe(self, host: str, port, table_name: str, action_name: str = DEFAULT_ACTION_NAME): ...

    @final
    @overload
    def unsubscribe(self, subscribe_info: SubscribeInfo): ...

    @final
    @dispatcher
    def unsubscribe(self, *args, **kwargs):
        raise TypeError("Invalid arguments for unsubscribe method.")

    @unsubscribe.register
    def _(self, host: str, port: int, table_name: str, action_name: str = DEFAULT_ACTION_NAME):
        subscribe_info = SubscribeInfo(host, port, table_name, action_name)
        return self._unsubscribe_internal(subscribe_info)

    @unsubscribe.register
    def _(self, subscribe_info: SubscribeInfo):
        return self._unsubscribe_internal(subscribe_info)

    def _unsubscribe_internal(self, info: SubscribeInfo):
        return self._call_cpp("unsubscribe", info.host, info.port, info.table_name, info.action_name)

    @property
    def topics(self) -> List[SubscribeInfo]:
        topics = self._call_cpp("getSubscriptionTopics")
        res = []
        for topic_str in topics:
            topic = SubscribeInfo.parse(topic_str)
            res.append(topic)
        return res

    @property
    def topic_strs(self) -> List[str]:
        return self._call_cpp("getSubscriptionTopics")

    @staticmethod
    def _assemble_status(d: Dict[str, Any]) -> SubscribeStatus:
        info = SubscribeInfo(
            host=d["host"], port=d["port"],
            table_name=d["table_name"], action_name=d["action_name"],
        )
        return SubscribeStatus(
            info=info,
            state=d["state"],
            last_error=d["last_error"],
            reconnect_attempts=d["reconnect_attempts"],
        )

    @final
    @overload
    def get_subscription_status(self, host: str, port: int, table_name: str, action_name: str = DEFAULT_ACTION_NAME) -> SubscribeStatus: ...

    @final
    @overload
    def get_subscription_status(self, subscribe_info: SubscribeInfo) -> SubscribeStatus: ...

    @final
    @dispatcher
    def get_subscription_status(self, *args, **kwargs):
        raise TypeError("Invalid arguments for get_subscription_status method.")

    @get_subscription_status.register
    def _(self, host: str, port: int, table_name: str, action_name: str = DEFAULT_ACTION_NAME) -> SubscribeStatus:
        return self._get_subscription_status_internal(SubscribeInfo(host, port, table_name, action_name))

    @get_subscription_status.register
    def _(self, subscribe_info: SubscribeInfo) -> SubscribeStatus:
        return self._get_subscription_status_internal(subscribe_info)

    def _get_subscription_status_internal(self, info: SubscribeInfo) -> SubscribeStatus:
        d = self._call_cpp("getSubscriptionStatus", info.host, info.port, info.table_name, info.action_name)
        return self._assemble_status(d)

    @property
    def subscription_statuses(self) -> Dict[str, SubscribeStatus]:
        raw = self._call_cpp("getSubscriptionStatuses")
        return {k: self._assemble_status(v) for k, v in raw.items()}


class ThreadedStreamingClientConfig(StreamingClientConfig):
    port: int = Field(0, ge=0)


class ThreadedClient(StreamingClient):
    def __init__(self, config: ThreadedStreamingClientConfig = None, **kwargs):
        super().__init__()
        config = organize_config(ThreadedStreamingClientConfig, config, kwargs)
        self._set_cpp(ddbcpp.ThreadedClient(config.model_dump()))

    @overload
    def subscribe(
        self,
        host: str,
        port: int,
        handler: Callable,
        table_name: str,
        action_name: str = DEFAULT_ACTION_NAME,
        *,
        offset: int = -1,
        resub: bool = False,
        filter: Union[str, NDArrayAnnotated, None] = None,
        msg_as_table: bool = False,
        batch_size: int = 0,
        throttle: float = 1.0,
        userid: str = "",
        password: str = "",
        stream_deserializer: Optional[StreamDeserializerAnnotated] = None,
        backup_sites: Optional[List[str]] = Field(default_factory=list),
        resubscribe_interval: int = 100,
        sub_once: bool = False,
    ) -> SubscribeInfo: ...

    @overload
    def subscribe(
        self,
        *,
        config: SubscriptionConfig = None,
        **kwargs,
    ) -> SubscribeInfo: ...

    def subscribe(
        self,
        host: str = None,
        port: int = None,
        handler: Callable = None,
        table_name: str = None,
        action_name: str = None,
        *,
        config: SubscriptionConfig = None,
        **kwargs,
    ) -> SubscribeInfo:
        if host is not None:
            kwargs['host'] = host
        if port is not None:
            kwargs['port'] = port
        if handler is not None:
            kwargs['handler'] = handler
        if table_name is not None:
            kwargs['table_name'] = table_name
        if action_name is not None:
            kwargs['action_name'] = action_name
        config = organize_config(SubscriptionConfig, config, kwargs)
        d = config.model_dump()
        d['stream_deserializer'] = (
            config.stream_deserializer.cpp
            if config.stream_deserializer
            else None
        )
        topic_str = self._call_cpp("subscribe", d)
        return SubscribeInfo.parse(topic_str)


class ThreadPooledStreamingClientConfig(ThreadedStreamingClientConfig):
    thread_count: int = Field(1)


class ThreadPooledClient(StreamingClient):
    def __init__(self, config: ThreadPooledStreamingClientConfig = None, **kwargs):
        super().__init__()
        config = organize_config(ThreadPooledStreamingClientConfig, config, kwargs)
        self._set_cpp(ddbcpp.ThreadPooledClient(config.model_dump()))

    @overload
    def subscribe(
        self,
        host: str,
        port: int,
        handler: Callable,
        table_name: str,
        action_name: str = DEFAULT_ACTION_NAME,
        *,
        offset: int = -1,
        resub: bool = False,
        filter: Union[str, NDArrayAnnotated, None] = None,
        msg_as_table: bool = False,
        batch_size: int = 0,
        throttle: float = 1.0,
        userid: str = "",
        password: str = "",
        stream_deserializer: Optional[StreamDeserializerAnnotated] = None,
        backup_sites: Optional[List[str]] = Field(default_factory=list),
        resubscribe_interval: int = 100,
        sub_once: bool = False,
    ) -> SubscribeInfo: ...

    @overload
    def subscribe(
        self,
        *,
        config: SubscriptionConfig = None,
        **kwargs,
    ) -> SubscribeInfo: ...

    def subscribe(
        self,
        host: str = None,
        port: int = None,
        handler: Callable = None,
        table_name: str = None,
        action_name: str = None,
        *,
        config: SubscriptionConfig = None,
        **kwargs,
    ) -> SubscribeInfo:
        if host is not None:
            kwargs['host'] = host
        if port is not None:
            kwargs['port'] = port
        if handler is not None:
            kwargs['handler'] = handler
        if table_name is not None:
            kwargs['table_name'] = table_name
        if action_name is not None:
            kwargs['action_name'] = action_name
        config = organize_config(SubscriptionConfig, config, kwargs)
        d = config.model_dump()
        d['stream_deserializer'] = config.stream_deserializer.cpp \
            if config.stream_deserializer else None
        topic_str = self._call_cpp("subscribe", d)
        return SubscribeInfo.parse(topic_str)
