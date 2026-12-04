"""Offline bundle: code + wheels in one zip, built with a stand-in for uv / pip."""
import hashlib
import os
import zipfile

import pytest

import talkdisk_bundle as tb
import talkdisk_update as tu
from test_update import make_src


class FakeTools:
    """Stands in for `uv pip compile` and `pip download`; records the commands."""

    def __init__(self):
        self.calls = []

    def __call__(self, cmd, cwd=None):
        self.calls.append(cmd)
        if cmd[:3] == ["uv", "pip", "compile"]:
            open(cmd[cmd.index("-o") + 1], "w").write("pyarrow==26.0.1\npyodbc==5.5.0\n")
        elif "download" in cmd:
            dest = cmd[cmd.index("-d") + 1]
            abi = cmd[cmd.index("--abi") + 1]
            for name in ("pyarrow-26.0.1", "pyodbc-5.5.0"):
                open(os.path.join(dest, "%s-%s-%s-win_amd64.whl" % (name, abi, abi)), "wb").write(b"wheel " + name.encode())
        else:
            raise tb.BundleError("no pip here")   # `python -m pip --version` -> falls back to uv tool run pip
        return ""


def build(tmp_path, tools=None, **kw):
    proj = make_src(tmp_path)
    (proj / "src" / "cleanup.py").write_text("print('cleanup')\n")
    (proj / "start_prod_agent.cmd").write_text("@echo off\r\n")
    (proj / ".env.example").write_text("A=1\n")
    tools = tools or FakeTools()
    return tb.build_bundle(str(proj), str(tmp_path / "out"), run=tools, **kw), tools


def test_bundle_contains_code_wheels_and_installer(tmp_path):
    res, tools = build(tmp_path, python_version="3.12")
    assert res["path"].endswith("talkdisk-bundle-9.9.9-cp312-win_amd64.zip")
    with zipfile.ZipFile(res["path"]) as z:
        names = set(z.namelist())
        top = "talkdisk-agent/"
        for n in ("src/prod_agent.py", "src/talkdisk_ops.py", "src/talkdisk_update.py", "src/cleanup.py",
                  "pyproject.toml", "uv.lock", "start_prod_agent.cmd", ".env.example", "install.cmd", "INSTALL.txt",
                  "SHA256SUMS.txt", "wheels/requirements.txt",
                  "wheels/pyarrow-26.0.1-cp312-cp312-win_amd64.whl", "wheels/pyodbc-5.5.0-cp312-cp312-win_amd64.whl"):
            assert top + n in names, n
        assert not any(n.endswith(".env") for n in names)
        assert top + "src/dev_client.py" in names     # every non-ignored workspace file ships
        install = z.read(top + "install.cmd").decode()
        assert "--no-index --find-links wheels" in install and "(3,12)" in install and "\r\n" in install
        sums = dict(reversed(line.split("  ", 1)) for line in z.read(top + "SHA256SUMS.txt").decode().splitlines())
        assert sums["src/prod_agent.py"] == hashlib.sha256(z.read(top + "src/prod_agent.py")).hexdigest()
    assert res["sha256"] == hashlib.sha256(open(res["path"], "rb").read()).hexdigest()
    compile_cmd = tools.calls[0]
    assert "windows" in compile_cmd and "3.12" in compile_cmd and compile_cmd.count("--extra") == 2
    dl = [c for c in tools.calls if "download" in c][0]
    assert dl[:4] == ["uv", "tool", "run", "pip"] and "--only-binary=:all:" in dl and "cp312" in dl


def test_bad_arguments_and_empty_download_are_refused(tmp_path):
    with pytest.raises(tb.BundleError, match="3.12"):
        build(tmp_path, python_version="312")
    with pytest.raises(tb.BundleError, match="platform"):
        build(tmp_path, platform="plan9")

    def empty(cmd, cwd=None):
        if cmd[:3] == ["uv", "pip", "compile"]:
            open(cmd[cmd.index("-o") + 1], "w").write("x==1\n")
            return ""
        if "download" in cmd:
            return ""
        raise tb.BundleError("no pip")
    with pytest.raises(tb.BundleError, match="expected only .whl"):
        build(tmp_path, tools=empty)


def test_linux_platform_lists_the_older_manylinux_tags_for_pip(tmp_path):
    _, tools = build(tmp_path, python_version="3.13", platform="manylinux_2_28_x86_64")
    dl = [c for c in tools.calls if "download" in c][0]
    plats = [dl[i + 1] for i, x in enumerate(dl) if x == "--platform"]
    assert plats == ["manylinux_2_28_x86_64", "manylinux_2_17_x86_64", "manylinux2014_x86_64"]
    assert "x86_64-manylinux_2_28" in tools.calls[0]
