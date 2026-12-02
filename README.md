# pairwise-main-thread-longtask

## 领域

应用开发

## 主题

主线程长任务与进度

## 说明

解析按异步分片、进度按阶段上报、关闭按可取消。

## 目录

- `desktop/__init__.py`
- `desktop/longtask.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_longtask.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
