"""六大能力与生命周期的行为测试（契约测试之外的语义验证）。"""

import threading
import time
from pathlib import Path

import pytest

import desktop.longtask as mod
from desktop.longtask import (
    CancelToken,
    ContentCache,
    Heartbeat,
    JobState,
    ParseError,
    Stage,
    StageProgress,
    mtl_cancelable,
    mtl_chunked_parse,
    mtl_content_cache,
    mtl_error_visible,
    mtl_heartbeat,
    mtl_stage_progress,
    build_longtask,
    determinism_longtask,
    fallback_longtask,
    load_longtask,
    metrics_longtask,
    render_longtask,
    replay_longtask,
    validate_longtask,
)


# ---------------------------------------------------------------------------
# 1. 异步分片
# ---------------------------------------------------------------------------

def test_chunked_parse_runs_off_caller_thread_and_succeeds(tmp_path):
    f = tmp_path / "big.txt"
    f.write_text("\n".join(f"line-{i}" for i in range(5000)), encoding="utf-8")

    job = mtl_chunked_parse(Path(f), wait=False)
    # 立即返回：调用线程没有被解析占住。
    assert job.state in (JobState.RUNNING, JobState.READY)
    assert job._thread.daemon is True
    job.wait(5)
    assert job.state is JobState.READY
    assert job.result.line_count == 5000
    assert job.chunks >= 1
    assert job.bytes_read == f.stat().st_size


def test_chunked_parse_accepts_arbitrary_scalar_input():
    # 契约风格的裸整数入参也必须产出非空结果而不是抛异常。
    job = mtl_chunked_parse(1)
    assert job.state is JobState.READY
    assert job.result is not None and job.result.line_count >= 1


# ---------------------------------------------------------------------------
# 2. 阶段进度
# ---------------------------------------------------------------------------

def test_stage_progress_monotonic_and_reaches_100():
    progress = mtl_stage_progress(1)
    assert progress.stage is Stage.READING
    progress.update(0.5)
    mid = progress.percent
    progress.enter(Stage.PARSING)
    progress.update(0.5)
    progress.complete()
    assert progress.percent == 100.0
    percents = [e.percent for e in progress.events]
    assert percents == sorted(percents)
    assert mid < 100.0
    assert all(0.0 <= p <= 100.0 for p in percents)


# ---------------------------------------------------------------------------
# 3. 可取消
# ---------------------------------------------------------------------------

class _SlowSource:
    """模拟持续产出的慢源，便于在中途取消。"""

    def __iter__(self):
        for i in range(100_000):
            time.sleep(0.002)
            yield f"slow-{i}\n".encode("utf-8")


def test_cancelable_stops_job_at_chunk_boundary():
    token = mtl_cancelable()
    assert isinstance(token, CancelToken)
    job = mtl_chunked_parse(_SlowSource(), wait=False, token=token,
                            chunk_size=1024)
    time.sleep(0.1)
    job.cancel("测试取消")
    assert job.wait(5) is JobState.CANCELED
    assert job.result is None
    assert job.error is not None and job.error.visible
    # 工作线程在取消后必须真正退出，不残留后台线程。
    job._thread.join(timeout=2)
    assert not job._thread.is_alive()


def test_cancel_token_shared_between_jobs():
    token = CancelToken()
    token.cancel("窗口关闭")
    with pytest.raises(ParseError):
        load_longtask(b"abc", token=token)


# ---------------------------------------------------------------------------
# 4. 内容缓存
# ---------------------------------------------------------------------------

def test_content_cache_hit_on_repeated_open(tmp_path):
    f = tmp_path / "same.txt"
    f.write_text("\n".join(f"row-{i}" for i in range(2000)), encoding="utf-8")
    cache = mtl_content_cache()

    first = build_longtask(Path(f), cache=cache)
    second = build_longtask(Path(f), cache=cache)
    assert first.state is JobState.READY and second.state is JobState.READY
    assert first.key == second.key
    assert metrics_longtask(second)["cache_hit"] is True
    stats = cache.stats()
    assert stats["hits"] == 1 and stats["misses"] >= 1
    assert stats["hit_rate"] > 0


def test_content_cache_lru_eviction():
    cache = ContentCache(max_bytes=4096, max_entries=2)
    keys = []
    for i in range(4):
        build = build_longtask(f"payload-{i}-" + "x" * 500, cache=cache)
        keys.append(build.key)
    assert cache.stats()["entries"] <= 2
    assert cache.stats()["evictions"] >= 2
    # 最早的键已被淘汰。
    assert cache.get(keys[0]) is None


# ---------------------------------------------------------------------------
# 5. 可见错误
# ---------------------------------------------------------------------------

def test_error_visible_for_missing_file(tmp_path):
    build = build_longtask(tmp_path / "missing.bin")
    assert build.state is JobState.FAILED
    view = render_longtask(build)
    assert view["error"] is not None and view["error"]["visible"] is True
    assert "message" in view["error"]


def test_error_visible_never_raises_on_weird_inputs():
    for bad in (None, 1, ValueError("x"), ParseError("坏分片", Stage.PARSING, True)):
        view = mtl_error_visible(bad)
        assert view.visible and view.message


def test_fallback_never_raises_and_shows_error(tmp_path):
    build = fallback_longtask(tmp_path / "nope.dat")
    assert build.state is JobState.FAILED
    assert build.error.visible
    # 降级结果同样可以被渲染成非空视图。
    assert render_longtask(build)["error"]["visible"] is True


def test_string_path_missing_is_error_but_plain_text_is_content():
    # 长得像路径的字符串缺失时必须报错，不能把路径文本当成文件内容。
    missing = build_longtask("/tmp/mtl-definitely-not-here/file.bin")
    assert missing.state is JobState.FAILED
    assert missing.error.visible and "不存在" in missing.error.message
    # 不含路径分隔符的普通字符串仍然作为文本内容解析。
    text = build_longtask("plain text content")
    assert text.state is JobState.READY
    assert text.result.raw == b"plain text content"


# ---------------------------------------------------------------------------
# 6. 心跳保活
# ---------------------------------------------------------------------------

def test_heartbeat_beats_and_stall_detection():
    hb = mtl_heartbeat(0.01, stall_timeout=0.05)
    assert isinstance(hb, Heartbeat)
    for _ in range(3):
        hb.beat()
        time.sleep(0.005)
    assert hb.beats == 3
    assert hb.stalled is False
    time.sleep(0.08)
    assert hb.stalled is True
    assert hb.stalls >= 1


def test_wait_pumps_heartbeat_without_blocking_ui(tmp_path):
    f = tmp_path / "hb.txt"
    f.write_text("x\n" * 1000, encoding="utf-8")
    hb = Heartbeat(interval=0.005)
    job = mtl_chunked_parse(Path(f), wait=False, heartbeat=hb)
    job.wait(5)
    assert job.state is JobState.READY
    assert hb.beats >= 1


# ---------------------------------------------------------------------------
# 生命周期入口
# ---------------------------------------------------------------------------

def test_render_states_cover_running_ready_failed(tmp_path):
    f = tmp_path / "r.txt"
    f.write_text("a\nb\nc\n", encoding="utf-8")
    ready = render_longtask(build_longtask(Path(f)))
    assert ready["state"] == "ready" and ready["line_count"] == 3

    failed = render_longtask(build_longtask(tmp_path / "missing"))
    assert failed["state"] == "failed" and failed["error"]

    bare = render_longtask(1)
    assert bare["state"] == "ready"


def test_validate_detects_tampered_result(tmp_path):
    build = build_longtask(b"hello\nworld")
    assert validate_longtask(build)["ok"] is True
    build.result.key = "0" * 64
    report = validate_longtask(build)
    assert report["ok"] is False and report["errors"]


def test_determinism_and_replay(tmp_path):
    f = tmp_path / "d.txt"
    f.write_text("\n".join(str(i) for i in range(3000)), encoding="utf-8")
    verdict = determinism_longtask(Path(f))
    assert verdict["deterministic"] is True and verdict["runs"] == 2
    assert len(set(verdict["keys"])) == 1

    events = replay_longtask(build_longtask(Path(f)))
    names = [e["name"] for e in events]
    assert "job.start" in names and "job.ready" in names
    assert [e["seq"] for e in events] == list(range(len(events)))


def test_audit_and_metrics_present(tmp_path):
    f = tmp_path / "m.txt"
    f.write_bytes(b"z" * 200_000)
    build = build_longtask(Path(f))
    m = metrics_longtask(build)
    assert m["bytes_read"] == 200_000 and m["chunks"] >= 1
    assert m["failed"] is False and m["duration"] >= 0.0
    log = mod.audit_longtask(build)
    assert log.events and log.names()[-1] == "job.ready"
