import pytest
import desktop.longtask as mod

CASES = [
    ("mtl_chunked_parse", (1,)),
    ("mtl_stage_progress", (1,)),
    ("mtl_cancelable", (1,)),
    ("mtl_content_cache", (1,)),
    ("mtl_error_visible", (1,)),
    ("mtl_heartbeat", (1,)),
    ("load_longtask", (1,)),
    ("build_longtask", (1,)),
    ("render_longtask", (1,)),
    ("validate_longtask", (1,)),
    ("metrics_longtask", (1,)),
    ("audit_longtask", (1,)),
    ("fallback_longtask", (1,)),
    ("determinism_longtask", (1,)),
    ("replay_longtask", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
