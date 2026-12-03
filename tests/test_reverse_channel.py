import threading
import time

import pytest

import dev_responder as dr
import talkdisk_prod as tp


@pytest.fixture
def responder(env):
    stop = threading.Event()
    t = threading.Thread(target=dr.serve_forever, args=(env.root, 0.1, None, stop), daemon=True)
    t.start()
    yield
    stop.set()
    t.join(2)


def test_kv_roundtrip(env, responder):
    tp.kv_set("etl.last_run", {"rows": 3})
    assert tp.kv_get("etl.last_run") == {"rows": 3}
    assert tp.kv_get("missing", default="d") == "d"
    with pytest.raises(KeyError):
        tp.kv_get("missing")
    assert [i["key"] for i in tp.kv_list("etl.")] == ["etl.last_run"]
    assert tp.kv_delete("etl.last_run") is True
    assert dr.kv_get("etl.last_run")["found"] is False


def test_ask_answer_and_decline(env, responder):
    out = {}

    def ask():
        out["answer"] = tp.ask_dev("Which month?", timeout=10)
    t = threading.Thread(target=ask)
    t.start()
    for _ in range(100):
        asks = dr.list_asks(env.root)
        if asks:
            break
        time.sleep(0.05)
    assert asks[0]["question"] == "Which month?"
    dr.reply(env.root, asks[0]["id"], "2026-11")
    t.join(5)
    assert out["answer"] == "2026-11"
    with pytest.raises(ValueError):
        dr.reply(env.root, asks[0]["id"], "again")  # already answered


def test_no_responder_times_out(env):
    with pytest.raises(tp.DevRequestError, match="no answer"):
        tp.kv_get("x", timeout=1)
