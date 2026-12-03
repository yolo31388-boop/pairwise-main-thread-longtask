# pairwise-main-thread-longtask

## 领域

应用开发

## 主题

主线程长任务与进度

## 说明

解析按异步分片、进度按阶段上报、关闭按可取消。针对桌面应用打开大文件的六类
问题，`desktop/longtask.py` 给出仅依赖标准库的完整实现：

| 问题 | 能力入口 | 实现要点 |
| --- | --- | --- |
| 同步解析导致界面「未响应」 | `mtl_chunked_parse` | 守护线程 + 固定大小分片（默认 64KiB），调用立即返回 `ParseJob`，主线程不阻塞 |
| 解析无进度、不知等待多久 | `mtl_stage_progress` | READING/PARSING/FINALIZING 加权阶段进度，每个分片上报事件，总进度单调不减到 100% |
| 关窗后线程仍在跑、内存占用 | `mtl_cancelable` | 协作式 `CancelToken`，分片边界响应取消；线程为 daemon，结束后必然退出、无残留 |
| 同文件重复打开重复解析 | `mtl_content_cache` | 内容 SHA-256 为键的 LRU 缓存，带字节容量与条目上限，重复打开直接命中 |
| 失败后界面停在空白 | `mtl_error_visible` | 任意异常归一化为 `ErrorView`（消息/阶段/可重试），失败路径永远有可渲染内容 |
| 主线程需要保活与卡死感知 | `mtl_heartbeat` | 心跳 + 看门狗，等待期间 `pump` 保活，超时无心跳判定 stalled |

### 生命周期入口

- `load_longtask`：分片加载字节，带进度/取消/心跳
- `build_longtask`：加载 → 缓存查找 → 异步解析的完整编排，失败归一化不抛裸异常
- `render_longtask`：把任务/构建结果渲染为界面可直接消费的视图字典
- `validate_longtask`：结构完整性校验（哈希、分片计数、空内容告警）
- `metrics_longtask`：耗时、字节、分片、行数、缓存命中、取消/失败指标
- `audit_longtask`：线程安全审计日志
- `fallback_longtask`：失败降级，优先恢复缓存结果，否则返回可见错误，自身绝不抛出
- `determinism_longtask`：同内容多次解析结果逐字节一致校验
- `replay_longtask`：按序回放审计事件，用于排障复现

## 目录

- `desktop/__init__.py`
- `desktop/longtask.py`：六大能力 + 九个生命周期入口
- `tests/test_longtask.py`：15 个参数化契约用例
- `tests/test_behavior.py`：六大能力与生命周期的行为用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。实现后：31 个用例全部通过。

## 端到端验证

20MB / 100 万行文件（强制小分片制造跨分片半行）：首次解析约 0.2s，二次打开
缓存命中约 0.03s，行内容首尾完整；缺失文件返回可见错误视图而非空白页；连续
打开/取消后无残留工作线程。
