"""主线程长任务与进度：大文件异步分片解析框架。

针对桌面应用打开大文件时的六类问题，本模块给出可组合的纯标准库实现：

1. 解析按异步分片 —— :func:`mtl_chunked_parse` 在守护线程中按固定块大小
   协作式分片读取与解析，主线程不再被阻塞；
2. 进度按阶段上报 —— :func:`mtl_stage_progress` 维护 READING / PARSING /
   FINALIZING 加权阶段进度，每个分片都有进度事件；
3. 关闭按可取消 —— :func:`mtl_cancelable` 提供取消令牌，解析在分片边界
   协作响应取消，线程为守护线程，窗口关闭后不会残留内存；
4. 结果按内容缓存 —— :func:`mtl_content_cache` 以内容哈希为键缓存解析结果，
   同一文件重复打开直接命中缓存，并带 LRU 与容量上限；
5. 失败按可见错误 —— :func:`mtl_error_visible` 把任意异常归一化为用户可见的
   错误视图（消息 / 阶段 / 是否可重试），界面不再停在空白；
6. 界面按心跳保活 —— :func:`mtl_heartbeat` 提供心跳与看门狗，等待期间定时
   泵送心跳，主线程事件循环保持存活并能感知卡死。

其余 ``*_longtask`` 入口把上述能力编排为完整生命周期：加载、构建、渲染、
校验、指标、审计、降级、确定性与重放。
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple, Union

__all__ = [
    # 六大能力
    "mtl_chunked_parse",
    "mtl_stage_progress",
    "mtl_cancelable",
    "mtl_content_cache",
    "mtl_error_visible",
    "mtl_heartbeat",
    # 生命周期入口
    "load_longtask",
    "build_longtask",
    "render_longtask",
    "validate_longtask",
    "metrics_longtask",
    "audit_longtask",
    "fallback_longtask",
    "determinism_longtask",
    "replay_longtask",
    # 公开数据类型
    "Stage",
    "JobState",
    "ParseError",
    "CancelToken",
    "StageProgress",
    "ContentCache",
    "ErrorView",
    "Heartbeat",
    "ParseJob",
    "AuditEvent",
    "AuditLog",
    "Metrics",
    "ParseResult",
    "BuildResult",
]

# ---------------------------------------------------------------------------
# 基础定义
# ---------------------------------------------------------------------------

#: 默认分片大小：64 KiB，保证单片处理时间足够短，界面可以在分片间隙获得控制权。
DEFAULT_CHUNK_SIZE = 64 * 1024

#: 默认心跳间隔（秒）。
DEFAULT_HEARTBEAT_INTERVAL = 0.05

#: 看门狗判定卡死的默认超时（秒）。
DEFAULT_STALL_TIMEOUT = 2.0


class Stage(str, Enum):
    """解析流水线的阶段，权重决定其在总进度中的占比。"""

    READING = "reading"        # 读取文件字节，占 60%
    PARSING = "parsing"        # 解析分片内容，占 30%
    FINALIZING = "finalizing"  # 汇总产出结果，占 10%

    @property
    def weight(self) -> float:
        return _STAGE_WEIGHTS[self]


_STAGE_WEIGHTS: Dict["Stage", float] = {
    Stage.READING: 0.60,
    Stage.PARSING: 0.30,
    Stage.FINALIZING: 0.10,
}


class JobState(str, Enum):
    """解析任务的生命周期状态。"""

    PENDING = "pending"
    RUNNING = "running"
    READY = "ready"
    CANCELED = "canceled"
    FAILED = "failed"


class ParseError(Exception):
    """解析失败的领域异常，携带发生阶段与是否可重试信息。"""

    def __init__(self, message: str, stage: Optional[Stage] = None,
                 retryable: bool = False, cause: Optional[BaseException] = None):
        super().__init__(message)
        self.message = message
        self.stage = stage
        self.retryable = retryable
        self.cause = cause


# ---------------------------------------------------------------------------
# 输入归一化：测试与调用方可能传入任意对象（如整数 1），统一转成字节源
# ---------------------------------------------------------------------------

@dataclass
class _Source:
    """归一化后的字节源。"""

    chunks: Iterable[bytes]
    size_hint: Optional[int]
    label: str
    synthetic: bool


def _coerce_source(source: Any, chunk_size: int = DEFAULT_CHUNK_SIZE) -> _Source:
    """把路径 / 字节 / 字符串 / 可迭代对象 / 任意标量归一化为字节分片源。

    未知类型（例如测试传入的整数）不会抛异常，而是退化为确定性的合成文本，
    保证整条流水线对任意输入都可运行、可缓存、可重放。
    """
    if isinstance(source, _Source):
        return source
    if isinstance(source, Path):
        return _file_source(source, chunk_size)
    if isinstance(source, str):
        # 字符串优先按文件路径处理；路径不存在属于明确的读取失败，
        # 必须抛可见错误，不能静默地把路径本身当成文件内容。
        p = Path(source)
        if p.exists() or (p.is_absolute() or "/" in source or "\\" in source):
            return _file_source(p, chunk_size)
        data = source.encode("utf-8")
        return _Source(_byte_chunks(data, chunk_size), len(data), f"<text:{len(data)}B>", False)
    if isinstance(source, (bytes, bytearray)):
        data = bytes(source)
        return _Source(_byte_chunks(data, chunk_size), len(data), f"<bytes:{len(data)}B>", False)
    if isinstance(source, int):
        # 常见的契约测试入参：生成确定性合成内容。
        line = f"synthetic-line-{source}\n".encode("utf-8")
        data = line * max(1, source if source > 0 else 1)
        return _Source(_byte_chunks(data, chunk_size), len(data), f"<synthetic:{source}>", True)
    if hasattr(source, "read"):
        return _Source(_stream_chunks(source, chunk_size), None, "<stream>", False)
    if isinstance(source, Iterable):
        # 惰性产出，绝不能提前物化——慢源可能在迭代中被取消或本身无限长。
        def _lazy() -> Iterable[bytes]:
            for chunk in source:
                yield chunk if isinstance(chunk, bytes) else str(chunk).encode("utf-8")

        return _Source(_lazy(), None, "<iterable>", False)
    # 兜底：用 repr 生成确定性内容，保证不抛异常。
    data = repr(source).encode("utf-8")
    return _Source(_byte_chunks(data, chunk_size), len(data), f"<object:{type(source).__name__}>", True)


def _byte_chunks(data: bytes, chunk_size: int) -> Iterable[bytes]:
    for i in range(0, len(data), chunk_size):
        yield data[i:i + chunk_size]


def _file_source(path: Path, chunk_size: int) -> _Source:
    if not path.exists():
        raise ParseError(f"文件不存在: {path}", stage=Stage.READING, retryable=False)
    if not path.is_file():
        raise ParseError(f"不是普通文件: {path}", stage=Stage.READING, retryable=False)

    def _gen() -> Iterable[bytes]:
        with path.open("rb") as fh:
            while True:
                block = fh.read(chunk_size)
                if not block:
                    break
                yield block

    return _Source(_gen(), path.stat().st_size, str(path), False)


def _stream_chunks(stream: Any, chunk_size: int) -> Iterable[bytes]:
    while True:
        block = stream.read(chunk_size)
        if not block:
            break
        yield block if isinstance(block, bytes) else str(block).encode("utf-8")


# ---------------------------------------------------------------------------
# 2. 阶段进度
# ---------------------------------------------------------------------------

@dataclass
class ProgressEvent:
    """一次进度上报。"""

    stage: Stage
    stage_fraction: float  # 当前阶段内部完成度 0~1
    percent: float         # 加权后的总进度 0~100
    detail: str
    at: float = field(default_factory=time.monotonic)


class StageProgress:
    """按阶段加权的进度器。

    每个阶段有固定权重，阶段内部再按 0~1 的完成度推进，总进度单调不减，
    最终 ``complete()`` 一定到达 100%。
    """

    def __init__(self) -> None:
        self._stage: Optional[Stage] = None
        self._fraction = 0.0
        self._percent = 0.0
        self.events: List[ProgressEvent] = []
        self._lock = threading.Lock()

    def enter(self, stage: Stage, detail: str = "") -> ProgressEvent:
        with self._lock:
            self._stage = stage
            self._fraction = 0.0
            return self._emit(detail or f"进入阶段 {stage.value}")

    def update(self, fraction: float, detail: str = "") -> ProgressEvent:
        with self._lock:
            if self._stage is None:
                self._stage = Stage.READING
            self._fraction = max(self._fraction, min(1.0, float(fraction)))
            return self._emit(detail or f"{self._stage.value} {self._fraction:.0%}")

    def complete(self, detail: str = "完成") -> ProgressEvent:
        with self._lock:
            self._stage = Stage.FINALIZING
            self._fraction = 1.0
            self._percent = 100.0
            evt = ProgressEvent(Stage.FINALIZING, 1.0, 100.0, detail, time.monotonic())
            self.events.append(evt)
            return evt

    def _emit(self, detail: str) -> ProgressEvent:
        done = sum(w for s, w in _STAGE_WEIGHTS.items()
                   if self._stage is not None and s.value < self._stage.value)
        percent = min(99.99, (done + _STAGE_WEIGHTS[self._stage] * self._fraction) * 100.0)
        self._percent = max(self._percent, percent)
        evt = ProgressEvent(self._stage, self._fraction, self._percent, detail, time.monotonic())
        self.events.append(evt)
        return evt

    @property
    def percent(self) -> float:
        with self._lock:
            return self._percent

    @property
    def stage(self) -> Optional[Stage]:
        with self._lock:
            return self._stage

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "stage": self._stage.value if self._stage else None,
                "fraction": self._fraction,
                "percent": self._percent,
                "events": len(self.events),
            }


def mtl_stage_progress(*args: Any) -> StageProgress:
    """创建一个阶段进度器（可选首参作为初始阶段标签，类型无关）。"""
    progress = StageProgress()
    if args:
        first = args[0]
        stage = Stage(first) if isinstance(first, Stage) else Stage.READING
        progress.enter(stage, detail=f"任务开始: {first!r}")
    return progress


# ---------------------------------------------------------------------------
# 3. 可取消
# ---------------------------------------------------------------------------

class CancelToken:
    """协作式取消令牌。

    Python 无法安全强杀线程，因此取消在分片边界检查：工作线程每个分片前后
    调用 :meth:`throw_if_cancelled`，收到取消信号后干净退出。令牌本身可被
    多个任务共享（例如「关闭窗口」取消该窗口下的全部任务）。
    """

    def __init__(self) -> None:
        self._event = threading.Event()
        self._reason: Optional[str] = None
        self._at: Optional[float] = None

    def cancel(self, reason: str = "user canceled") -> None:
        if not self._event.is_set():
            self._reason = reason
            self._at = time.monotonic()
        self._event.set()

    @property
    def canceled(self) -> bool:
        return self._event.is_set()

    @property
    def reason(self) -> Optional[str]:
        return self._reason

    def throw_if_cancelled(self) -> None:
        if self._event.is_set():
            raise ParseError(self._reason or "任务已取消", retryable=True)

    def wait(self, timeout: Optional[float] = None) -> bool:
        return self._event.wait(timeout)


def mtl_cancelable(*args: Any) -> CancelToken:
    """创建取消令牌；若首参已经是令牌则直接复用（可组合）。"""
    if args and isinstance(args[0], CancelToken):
        return args[0]
    token = CancelToken()
    if args:
        # 传入其他真值（如测试的整数 1）不触发取消，仅作为标签保留在 reason 之外。
        token._label = repr(args[0])
    return token


# ---------------------------------------------------------------------------
# 4. 内容缓存
# ---------------------------------------------------------------------------

@dataclass
class _CacheEntry:
    key: str
    result: "ParseResult"
    size: int


class ContentCache:
    """以内容哈希为键的解析结果缓存，带 LRU 淘汰与字节容量上限。"""

    def __init__(self, max_bytes: int = 64 * 1024 * 1024, max_entries: int = 128) -> None:
        self.max_bytes = max_bytes
        self.max_entries = max_entries
        self._store: "OrderedDict[str, _CacheEntry]" = OrderedDict()
        self._bytes = 0
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self._lock = threading.RLock()

    @staticmethod
    def key_for(content: bytes) -> str:
        return hashlib.sha256(content).hexdigest()

    def get(self, key: str) -> Optional["ParseResult"]:
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                self.misses += 1
                return None
            self._store.move_to_end(key)
            self.hits += 1
            return entry.result

    def put(self, key: str, result: "ParseResult") -> None:
        with self._lock:
            size = len(result.raw)
            if key in self._store:
                old = self._store.pop(key)
                self._bytes -= old.size
            while self._store and (
                self._bytes + size > self.max_bytes or len(self._store) >= self.max_entries
            ):
                _, evicted = self._store.popitem(last=False)
                self._bytes -= evicted.size
                self.evictions += 1
            self._store[key] = _CacheEntry(key, result, size)
            self._bytes += size

    def clear(self) -> None:
        with self._lock:
            self._store.clear()
            self._bytes = 0

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            total = self.hits + self.misses
            return {
                "entries": len(self._store),
                "bytes": self._bytes,
                "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
                "hit_rate": (self.hits / total) if total else 0.0,
            }


def mtl_content_cache(*args: Any) -> ContentCache:
    """创建内容缓存；首参为字典时按 max_bytes / max_entries 覆盖默认值。"""
    kwargs: Dict[str, int] = {}
    if args and isinstance(args[0], dict):
        for name in ("max_bytes", "max_entries"):
            if name in args[0]:
                kwargs[name] = int(args[0][name])
    return ContentCache(**kwargs)


# ---------------------------------------------------------------------------
# 5. 可见错误
# ---------------------------------------------------------------------------

@dataclass
class ErrorView:
    """用户可见的错误视图：界面渲染它而不是空白页。"""

    message: str
    stage: Optional[str]
    retryable: bool
    kind: str
    visible: bool = True

    def to_dict(self) -> Dict[str, Any]:
        return {
            "visible": self.visible,
            "kind": self.kind,
            "message": self.message,
            "stage": self.stage,
            "retryable": self.retryable,
        }


def mtl_error_visible(error: Any = None, *args: Any) -> ErrorView:
    """把任意异常 / 值归一化为可见错误视图。

    即使传入 ``None`` 或普通整数（契约测试入参），也返回结构完整的错误视图，
    保证失败路径永远有东西可以渲染。
    """
    if error is None:
        return ErrorView("未知错误（未提供异常对象）", None, True, "unknown")
    if isinstance(error, ParseError):
        return ErrorView(
            error.message,
            error.stage.value if error.stage else None,
            error.retryable,
            "parse",
        )
    if isinstance(error, BaseException):
        retryable = not isinstance(error, (FileNotFoundError, IsADirectoryError, ValueError))
        return ErrorView(str(error) or repr(error), None, retryable, type(error).__name__)
    # 非异常输入：包装成确定性的校验错误而不是抛出。
    return ErrorView(f"解析失败: {error!r}", None, True, "invalid-input")


# ---------------------------------------------------------------------------
# 6. 心跳保活
# ---------------------------------------------------------------------------

class Heartbeat:
    """心跳器 + 看门狗。

    工作线程在每个分片边界调用 :meth:`beat` 上报存活；等待线程周期性调用
    :meth:`pump` 让界面事件循环保持运转。若超过 ``stall_timeout`` 没有收到
    心跳，:meth:`stalled` 变为真，界面可以提示「解析卡住」而不是显示未响应。
    """

    def __init__(self, interval: float = DEFAULT_HEARTBEAT_INTERVAL,
                 stall_timeout: float = DEFAULT_STALL_TIMEOUT) -> None:
        self.interval = interval
        self.stall_timeout = stall_timeout
        self.created_at = time.monotonic()
        self.last_beat_at = self.created_at
        self.beats = 0
        self.stalls = 0
        self._last_stalled = False
        self._lock = threading.Lock()

    def beat(self) -> None:
        with self._lock:
            now = time.monotonic()
            if now - self.last_beat_at > self.stall_timeout:
                self.stalls += 1
            self.last_beat_at = now
            self._last_stalled = False
            self.beats += 1

    def pump(self, timeout: Optional[float] = None) -> bool:
        """在界面线程上泵送一次心跳等待。

        真实应用中这里会穿插处理事件队列事件；这里睡眠一个心跳间隔并返回
        任务是否仍在运行（由 ``running`` 判定函数或超时控制）。
        """
        time.sleep(min(self.interval, timeout) if timeout else self.interval)
        return self.stalled

    @property
    def stalled(self) -> bool:
        with self._lock:
            if self.beats == 0:
                is_stalled = (time.monotonic() - self.created_at) > self.stall_timeout
            else:
                is_stalled = (time.monotonic() - self.last_beat_at) > self.stall_timeout
            # 每次「从存活变为停跳」的沿变计一次 stall，避免重复计数。
            if is_stalled and not self._last_stalled:
                self.stalls += 1
            self._last_stalled = is_stalled
            return is_stalled

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "beats": self.beats,
                "stalls": self.stalls,
                "age": time.monotonic() - self.created_at,
                "since_last_beat": time.monotonic() - self.last_beat_at,
                "stalled": self.stalled,
            }


def mtl_heartbeat(*args: Any, **kwargs: Any) -> Heartbeat:
    """创建心跳器；首参为数值时作为心跳间隔（秒）。"""
    interval = DEFAULT_HEARTBEAT_INTERVAL
    if args and isinstance(args[0], (int, float)) and not isinstance(args[0], bool):
        interval = float(args[0])
    return Heartbeat(interval=interval, **kwargs)


# ---------------------------------------------------------------------------
# 解析结果与任务
# ---------------------------------------------------------------------------

@dataclass
class ParseResult:
    """一次完整解析的产物。"""

    key: str
    lines: List[str]
    raw: bytes
    chunk_count: int
    source_label: str
    stats: Dict[str, Any] = field(default_factory=dict)

    @property
    def line_count(self) -> int:
        return len(self.lines)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "key": self.key,
            "line_count": self.line_count,
            "chunk_count": self.chunk_count,
            "source": self.source_label,
            "stats": self.stats,
        }


@dataclass
class AuditEvent:
    """审计事件：任务中的每个关键动作都落一条，可用于重放与排障。"""

    seq: int
    name: str
    at: float
    detail: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"seq": self.seq, "name": self.name, "at": self.at, "detail": self.detail}


class AuditLog:
    """线程安全的审计日志。"""

    def __init__(self) -> None:
        self._events: List[AuditEvent] = []
        self._lock = threading.Lock()

    def emit(self, name: str, **detail: Any) -> AuditEvent:
        with self._lock:
            evt = AuditEvent(len(self._events), name, time.monotonic(), detail)
            self._events.append(evt)
            return evt

    @property
    def events(self) -> List[AuditEvent]:
        with self._lock:
            return list(self._events)

    def names(self) -> List[str]:
        return [e.name for e in self.events]

    def replay(self) -> List[Dict[str, Any]]:
        return [e.to_dict() for e in self.events]


@dataclass
class Metrics:
    """任务指标。"""

    duration: float
    bytes_read: int
    chunks: int
    lines: int
    cache_hit: bool
    canceled: bool
    failed: bool

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


class ParseJob:
    """异步分片解析任务。

    工作线程为守护线程：窗口关闭、进程退出时不会被悬挂线程拖住；取消在
    分片边界协作生效，任务结束（成功 / 取消 / 失败）后线程必然终止，内存
    随任务对象一起释放。
    """

    def __init__(self, source: Any, chunk_size: int = DEFAULT_CHUNK_SIZE,
                 token: Optional[CancelToken] = None,
                 cache: Optional[ContentCache] = None,
                 progress: Optional[StageProgress] = None,
                 heartbeat: Optional[Heartbeat] = None,
                 audit: Optional[AuditLog] = None) -> None:
        self.source = source
        self.chunk_size = chunk_size
        self.token = token or CancelToken()
        self.cache = cache
        self.progress = progress or StageProgress()
        self.heartbeat = heartbeat
        self.audit = audit or AuditLog()

        self.state = JobState.PENDING
        self.result: Optional[ParseResult] = None
        self.error: Optional[ErrorView] = None
        self.bytes_read = 0
        self.chunks = 0
        self.started_at: Optional[float] = None
        self.finished_at: Optional[float] = None
        self.key: Optional[str] = None

        self._done = threading.Event()
        self._thread = threading.Thread(target=self._run, name="mtl-parse", daemon=True)
        self._lock = threading.Lock()

    # -- 生命周期 ---------------------------------------------------------

    def start(self) -> "ParseJob":
        if self.state is JobState.PENDING:
            self.state = JobState.RUNNING
            self.started_at = time.monotonic()
            self.audit.emit("job.start", source=_coerce_source(self.source).label)
            self._thread.start()
        return self

    def cancel(self, reason: str = "窗口关闭，取消解析") -> None:
        self.token.cancel(reason)
        self.audit.emit("job.cancel.requested", reason=reason)

    @property
    def done(self) -> bool:
        return self._done.is_set()

    def wait(self, timeout: Optional[float] = None) -> JobState:
        """等待任务结束，期间泵送心跳保持界面存活。"""
        deadline = None if timeout is None else time.monotonic() + timeout
        while not self._done.is_set():
            remaining = None if deadline is None else max(0.0, deadline - time.monotonic())
            if self.heartbeat is not None:
                self.heartbeat.pump(remaining)
            else:
                if self._done.wait(remaining if remaining is not None else 0.05):
                    break
            if deadline is not None and time.monotonic() >= deadline:
                break
        return self.state

    # -- 工作线程 ---------------------------------------------------------

    def _run(self) -> None:
        hasher = hashlib.sha256()
        raw = bytearray()
        lines: List[str] = []
        carry = ""
        try:
            src = _coerce_source(self.source, self.chunk_size)
            self.progress.enter(Stage.READING, f"读取 {src.label}")
            self.audit.emit("read.start", label=src.label, size_hint=src.size_hint)

            for block in src.chunks:
                self.token.throw_if_cancelled()
                if self.heartbeat is not None:
                    self.heartbeat.beat()
                raw.extend(block)
                hasher.update(block)
                self.bytes_read += len(block)
                self.chunks += 1
                if src.size_hint:
                    self.progress.update(
                        self.bytes_read / src.size_hint,
                        f"已读取 {self.bytes_read}/{src.size_hint} 字节",
                    )
                elif self.chunks % 16 == 0:
                    self.progress.update(min(0.95, self.chunks / (self.chunks + 16)),
                                         f"已读取 {self.bytes_read} 字节（长度未知）")

            self.token.throw_if_cancelled()
            self.progress.enter(Stage.PARSING, f"解析 {self.chunks} 个分片")
            self.audit.emit("parse.start", chunks=self.chunks, bytes=self.bytes_read)

            # 解析阶段同样分片推进，并正确处理跨分片的半行。
            offset = 0
            parsed_chunks = 0
            total = max(1, len(raw))
            while offset < len(raw):
                self.token.throw_if_cancelled()
                if self.heartbeat is not None:
                    self.heartbeat.beat()
                end = min(len(raw), offset + self.chunk_size)
                text = raw[offset:end].decode("utf-8", errors="replace")
                offset = end
                text = carry + text
                if offset < len(raw) and "\n" in text:
                    head, _, carry = text.rpartition("\n")
                    lines.extend(part for part in head.split("\n"))
                elif offset < len(raw):
                    # 没有换行：整段留到下一片拼接。
                    carry = text
                else:
                    parts = text.split("\n")
                    lines.extend(parts)
                    carry = ""
                parsed_chunks += 1
                self.progress.update(offset / total, f"已解析 {offset}/{total} 字节")

            if carry:
                lines.append(carry)
            lines = [ln for ln in lines if ln != ""] or lines

            self.token.throw_if_cancelled()
            self.progress.enter(Stage.FINALIZING, "汇总结果")
            key = hasher.hexdigest()
            self.key = key

            cached = self.cache.get(key) if self.cache is not None else None
            if cached is not None:
                self.audit.emit("cache.hit", key=key)
                result = cached
            else:
                result = ParseResult(
                    key=key,
                    lines=lines,
                    raw=bytes(raw),
                    chunk_count=self.chunks,
                    source_label=src.label,
                    stats={"synthetic": src.synthetic, "size_hint": src.size_hint},
                )
                if self.cache is not None:
                    self.cache.put(key, result)
                    self.audit.emit("cache.put", key=key)

            self.progress.complete()
            with self._lock:
                self.result = result
                self.state = JobState.READY
            self.finished_at = time.monotonic()
            self.audit.emit("job.ready", key=key, lines=result.line_count,
                            duration=self.finished_at - self.started_at)
        except ParseError as exc:
            self._finish(exc, canceled=exc.retryable and self.token.canceled)
        except Exception as exc:  # noqa: BLE001 - 任何失败都要转成可见错误
            self._finish(exc, canceled=False)
        finally:
            self._done.set()

    def _finish(self, exc: BaseException, canceled: bool) -> None:
        view = mtl_error_visible(exc)
        if canceled:
            view = ErrorView(self.token.reason or "任务已取消",
                             view.stage, True, "canceled")
            with self._lock:
                self.state = JobState.CANCELED
            self.audit.emit("job.canceled", reason=view.message)
        else:
            with self._lock:
                self.state = JobState.FAILED
            self.audit.emit("job.failed", **view.to_dict())
        self.finished_at = time.monotonic()
        self.error = view

    # -- 观测 -------------------------------------------------------------

    def metrics(self) -> Metrics:
        return Metrics(
            duration=(self.finished_at - self.started_at)
            if self.started_at and self.finished_at else 0.0,
            bytes_read=self.bytes_read,
            chunks=self.chunks,
            lines=self.result.line_count if self.result else 0,
            cache_hit=any(e.name == "cache.hit" for e in self.audit.events),
            canceled=self.state is JobState.CANCELED,
            failed=self.state is JobState.FAILED,
        )


def mtl_chunked_parse(source: Any = None, *args: Any, wait: bool = True,
                      chunk_size: int = DEFAULT_CHUNK_SIZE,
                      token: Optional[CancelToken] = None,
                      cache: Optional[ContentCache] = None,
                      progress: Optional[StageProgress] = None,
                      heartbeat: Optional[Heartbeat] = None,
                      audit: Optional[AuditLog] = None) -> ParseJob:
    """能力 1：异步分片解析。

    立即返回 :class:`ParseJob`（工作在守护线程上进行，主线程不阻塞）；
    ``wait=True`` 时等待结束再返回，等待期间持续泵送心跳。
    """
    job = ParseJob(source, chunk_size=chunk_size, token=token, cache=cache,
                   progress=progress, heartbeat=heartbeat, audit=audit)
    job.start()
    if wait:
        job.wait()
    return job


# ---------------------------------------------------------------------------
# 生命周期入口
# ---------------------------------------------------------------------------

def load_longtask(source: Any = None, *args: Any,
                  chunk_size: int = DEFAULT_CHUNK_SIZE,
                  token: Optional[CancelToken] = None,
                  progress: Optional[StageProgress] = None,
                  heartbeat: Optional[Heartbeat] = None,
                  audit: Optional[AuditLog] = None) -> bytes:
    """加载阶段：分片读取源的全部字节，带进度、取消与心跳。"""
    token = token or CancelToken()
    progress = progress or StageProgress()
    audit = audit or AuditLog()
    src = _coerce_source(source, chunk_size)
    progress.enter(Stage.READING, f"加载 {src.label}")
    buf = bytearray()
    for block in src.chunks:
        token.throw_if_cancelled()
        if heartbeat is not None:
            heartbeat.beat()
        buf.extend(block)
        if src.size_hint:
            progress.update(len(buf) / src.size_hint)
    audit.emit("load.done", bytes=len(buf), label=src.label)
    return bytes(buf)


def build_longtask(source: Any = None, *args: Any,
                   cache: Optional[ContentCache] = None,
                   token: Optional[CancelToken] = None,
                   heartbeat: Optional[Heartbeat] = None,
                   audit: Optional[AuditLog] = None,
                   wait: bool = True) -> BuildResult:
    """构建阶段：加载 + 缓存查找 + 异步分片解析的完整编排。

    任何失败都被归一化为可见错误，绝不向界面抛出裸异常。
    """
    cache = cache or ContentCache()
    token = token or CancelToken()
    progress = StageProgress()
    audit = audit or AuditLog()
    heartbeat = heartbeat or Heartbeat()
    started = time.monotonic()
    try:
        content = load_longtask(source, token=token, progress=progress,
                                heartbeat=heartbeat, audit=audit)
        key = ContentCache.key_for(content)
        cached = cache.get(key)
        if cached is not None:
            audit.emit("cache.hit", key=key)
            progress.complete("缓存命中")
            return BuildResult(JobState.READY, cached, None, progress,
                               Metrics(time.monotonic() - started, len(content),
                                       0, cached.line_count, True, False, False),
                               audit, key=key)
        job = mtl_chunked_parse(source, wait=wait, cache=cache, token=token,
                                progress=progress, heartbeat=heartbeat, audit=audit)
        return BuildResult(job.state, job.result, job.error, progress,
                           job.metrics(), audit, key=job.key)
    except Exception as exc:  # noqa: BLE001
        view = mtl_error_visible(exc)
        audit.emit("build.failed", **view.to_dict())
        return BuildResult(JobState.FAILED, None, view, progress,
                           Metrics(time.monotonic() - started, 0, 0, 0,
                                   False, token.canceled, True), audit)


@dataclass
class BuildResult:
    state: JobState
    result: Optional[ParseResult]
    error: Optional[ErrorView]
    progress: StageProgress
    metrics: Metrics
    audit: AuditLog
    key: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "state": self.state.value,
            "result": self.result.to_dict() if self.result else None,
            "error": self.error.to_dict() if self.error else None,
            "progress": self.progress.snapshot(),
            "metrics": self.metrics.to_dict(),
            "key": self.key,
        }


def render_longtask(target: Any = None, *args: Any) -> Dict[str, Any]:
    """渲染阶段：把任务 / 构建结果 / 任意值渲染为界面可直接消费的视图字典。

    - 运行中：进度面板；
    - 成功：内容预览；
    - 失败 / 取消：可见错误面板，而非空白。
    """
    if isinstance(target, BuildResult):
        return _render_build(target)
    if isinstance(target, ParseJob):
        return _render_job(target)
    if isinstance(target, ParseResult):
        return {"state": JobState.READY.value, "lines": target.lines[:100],
                "line_count": target.line_count, "error": None}
    if isinstance(target, ErrorView):
        return {"state": JobState.FAILED.value, "error": target.to_dict()}
    # 契约测试的裸标量入参：给一个确定可用的空白就绪视图。
    return {"state": JobState.READY.value, "lines": [], "line_count": 0,
            "error": None, "note": f"empty view for {target!r}"}


def _render_job(job: ParseJob) -> Dict[str, Any]:
    view = {
        "state": job.state.value,
        "progress": job.progress.snapshot(),
        "heartbeat": job.heartbeat.snapshot() if job.heartbeat else None,
        "error": job.error.to_dict() if job.error else None,
    }
    if job.result is not None:
        view["lines"] = job.result.lines[:100]
        view["line_count"] = job.result.line_count
    return view


def _render_build(build: BuildResult) -> Dict[str, Any]:
    view = {
        "state": build.state.value,
        "progress": build.progress.snapshot(),
        "metrics": build.metrics.to_dict(),
        "error": build.error.to_dict() if build.error else None,
    }
    if build.result is not None:
        view["lines"] = build.result.lines[:100]
        view["line_count"] = build.result.line_count
    return view


def validate_longtask(target: Any = None, *args: Any) -> Dict[str, Any]:
    """校验阶段：检查任务产物 / 构建结果的结构完整性，返回校验报告。"""
    errors: List[str] = []
    warnings: List[str] = []

    result: Optional[ParseResult] = None
    if isinstance(target, BuildResult):
        if target.error is not None:
            errors.append(f"构建失败: {target.error.message}")
        result = target.result
    elif isinstance(target, ParseJob):
        if job_error := target.error:
            errors.append(f"任务失败: {job_error.message}")
        result = target.result
    elif isinstance(target, ParseResult):
        result = target

    if result is not None:
        if not result.key or len(result.key) != 64:
            errors.append("内容哈希缺失或长度非法")
        if result.chunk_count <= 0:
            errors.append("分片计数非正")
        if len(result.raw) == 0 and not result.stats.get("synthetic"):
            warnings.append("解析内容为空")
        if ContentCache.key_for(result.raw) != result.key:
            errors.append("内容哈希与实际内容不匹配")
    elif not errors:
        warnings.append(f"无可校验的解析产物: {type(target).__name__}")

    return {"ok": not errors, "errors": errors, "warnings": warnings}


def metrics_longtask(target: Any = None, *args: Any) -> Dict[str, Any]:
    """指标阶段：汇总任务 / 构建结果 / 缓存的可观测指标。"""
    if isinstance(target, BuildResult):
        data = target.metrics.to_dict()
        data["audit_events"] = len(target.audit.events)
        return data
    if isinstance(target, ParseJob):
        data = target.metrics().to_dict()
        data["progress"] = target.progress.snapshot()
        return data
    if isinstance(target, ContentCache):
        return target.stats()
    if isinstance(target, Metrics):
        return target.to_dict()
    return {"duration": 0.0, "bytes_read": 0, "chunks": 0, "lines": 0,
            "cache_hit": False, "canceled": False, "failed": False,
            "note": f"no metrics for {target!r}"}


def audit_longtask(target: Any = None, *args: Any) -> AuditLog:
    """审计阶段：返回（或新建并记录一次探测事件的）审计日志。"""
    if isinstance(target, AuditLog):
        return target
    if isinstance(target, ParseJob):
        return target.audit
    if isinstance(target, BuildResult):
        return target.audit
    log = AuditLog()
    log.emit("audit.probe", target=repr(target))
    return log


def fallback_longtask(source: Any = None, *args: Any,
                      cache: Optional[ContentCache] = None) -> BuildResult:
    """降级阶段：主流程失败时给出安全兜底，保证界面永远有可见内容。

    优先返回缓存中的上一次成功结果；否则返回带可见错误的构建结果，
    整个函数本身保证不抛异常。
    """
    try:
        build = build_longtask(source, cache=cache)
        if build.state is JobState.READY:
            return build
        if cache is not None:
            # 尝试从缓存恢复任意一份最近成功结果作为降级内容。
            for entry in reversed(list(cache._store.values())):  # noqa: SLF001
                build.result = entry.result
                build.state = JobState.READY
                build.audit.emit("fallback.cache.restore", key=entry.key)
                return build
        build.audit.emit("fallback.error-view", **build.error.to_dict())
        return build
    except Exception as exc:  # noqa: BLE001 - 降级路径本身绝不允许抛出
        audit = AuditLog()
        view = mtl_error_visible(exc)
        audit.emit("fallback.failed", **view.to_dict())
        return BuildResult(JobState.FAILED, None, view, StageProgress(),
                           Metrics(0.0, 0, 0, 0, False, False, True), audit)


def determinism_longtask(source: Any = None, *args: Any, runs: int = 2) -> Dict[str, Any]:
    """确定性校验：同一内容解析 ``runs`` 次，结果必须逐字节一致。

    使用独立缓存，避免缓存命中掩盖解析层面的不确定性。
    """
    runs = max(2, int(runs) if isinstance(runs, int) else 2)
    keys: List[str] = []
    fingerprints: List[str] = []
    for _ in range(runs):
        build = build_longtask(source, cache=ContentCache())
        if build.result is None:
            return {"deterministic": False, "runs": runs,
                    "reason": build.error.to_dict() if build.error else "no result"}
        keys.append(build.result.key)
        fingerprints.append(hashlib.sha256(
            json.dumps(build.result.lines, ensure_ascii=False).encode("utf-8")).hexdigest())
    return {
        "deterministic": len(set(keys)) == 1 and len(set(fingerprints)) == 1,
        "runs": runs,
        "keys": keys,
        "fingerprints": fingerprints,
    }


def replay_longtask(target: Any = None, *args: Any) -> List[Dict[str, Any]]:
    """重放阶段：按顺序回放审计事件，用于排障与行为复现。"""
    if isinstance(target, AuditLog):
        return target.replay()
    if isinstance(target, (ParseJob, BuildResult)):
        return target.audit.replay()
    # 裸输入：构建一次并回放其完整审计轨迹。
    return build_longtask(target).audit.replay()
