"""DEV: build an offline install bundle for PROD (code + all wheels), for a PROD that cannot reach GitHub or PyPI.

    python src/talkdisk_bundle.py --python 3.12 --platform win_amd64          # -> <root>/bundles/<name>.zip
    python src/dev_client.py bundle --python 3.12 --platform win_amd64        # same thing

The zip holds the prod code (src/), pyproject.toml, uv.lock, start_prod_agent.cmd, .env.example, every wheel
the prod extras need (wheels/*.whl, for PROD's Python version and platform) and an install.cmd. On PROD:

    extract the zip, run install.cmd (creates .venv and installs ONLY from wheels/, no network),
    copy .env.example to .env and fill it in, run start_prod_agent.cmd

--python must match the Python that PROD runs (its minor version, e.g. 3.12): the compiled wheels (pyarrow,
pyodbc) are built per version. Check with `python --version` on PROD. The bundle needs `uv` and internet on THIS
machine only. The pinned list it installs is wheels/requirements.txt (resolved for the target at build time).

The bundle is not signed (PROD has no key yet when it is first installed): compare the SHA-256 printed here with
`Get-FileHash` on PROD. Later code updates go through the signed `agent.update` path.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile

import talkdisk_common as tc
import talkdisk_update as tu

BUNDLES = "bundles"
EXTRAS = ("data", "sql")
# pip --platform value -> uv --python-platform value (only what we can resolve and test for)
PLATFORMS = {"win_amd64": "windows", "manylinux2014_x86_64": "x86_64-manylinux2014",
             "manylinux_2_28_x86_64": "x86_64-manylinux_2_28"}
# pip does not expand a manylinux tag to the older ones it accepts: list them (wheels are often tagged 2_17)
PIP_PLATFORMS = {"win_amd64": ("win_amd64",),
                 "manylinux2014_x86_64": ("manylinux_2_17_x86_64", "manylinux2014_x86_64"),
                 "manylinux_2_28_x86_64": ("manylinux_2_28_x86_64", "manylinux_2_17_x86_64", "manylinux2014_x86_64")}
EXTRA_CODE = ("cleanup.py",)
EXTRA_TOP = ("start_prod_agent.cmd", ".env.example")
_PY = re.compile(r"^3\.\d{1,2}$")

INSTALL_CMD = r"""@echo off
REM Offline install: creates .venv here and installs ONLY from wheels\ (no network needed).
setlocal
cd /d "%~dp0"
python --version
python -c "import sys; assert sys.version_info[:2]==(PYMAJOR,PYMINOR), 'This bundle is for Python PYVERSION, found ' + sys.version" || (echo [talkdisk] wrong Python version & exit /b 1)
if not exist ".venv\Scripts\python.exe" python -m venv .venv || exit /b 1
".venv\Scripts\python.exe" -m pip install --no-index --find-links wheels -r wheels\requirements.txt || exit /b 1
".venv\Scripts\python.exe" -c "import pyarrow, deltalake, pyodbc; print('[talkdisk] dependencies OK')" || exit /b 1
if not exist ".env" echo [talkdisk] next: copy .env.example to .env and fill it in, then run start_prod_agent.cmd
"""

INSTALL_TXT = """talkdisk PROD offline bundle
=============================
Built for Python PYVERSION, platform PLATFORM. Agent version AGENTVERSION, built BUILT.

1. Extract this zip to a LOCAL folder on PROD, e.g. C:\\talkdisk-agent  (the folder talkdisk-agent inside it).
2. Check the zip with: Get-FileHash <zip> -Algorithm SHA256   (compare with the value DEV printed).
   SHA256SUMS.txt inside lists every file for the same purpose.
3. Run install.cmd. It creates .venv and installs only from wheels\\. Nothing is downloaded.
4. Copy .env.example to .env and fill it in (including TALKDISK_UPDATE_KEY, the same value as on DEV).
5. Install the Microsoft "ODBC Driver 18 for SQL Server" if sql.select is needed (not a pip package).
6. Run start_prod_agent.cmd (it uses .venv automatically).

Old flat-layout install: delete the old *.py files next to .env first.
"""


class BundleError(Exception):
    pass


def _run(cmd, cwd=None):
    proc = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                          stdin=subprocess.DEVNULL, timeout=1800)
    if proc.returncode != 0:
        raise BundleError("%s failed (exit %d): %s" % (" ".join(cmd[:4]), proc.returncode,
                                                     (proc.stderr or proc.stdout).strip()[-1500:]))
    return proc.stdout


def _pip_cmd(run_check):
    """pip on this machine, else a throw-away pip through uv (`uv tool run pip`)."""
    try:
        run_check([sys.executable, "-m", "pip", "--version"])
        return [sys.executable, "-m", "pip"]
    except BundleError:
        return ["uv", "tool", "run", "pip"]


def _sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def build_bundle(project_dir, out_dir, python_version="3.12", platform="win_amd64", run=_run):
    """Resolve + download the wheels, then write the bundle zip. Returns a dict with path, sha256, wheels."""
    if not _PY.match(python_version):
        raise BundleError("--python must look like 3.12")
    if platform not in PLATFORMS:
        raise BundleError("--platform must be one of: %s" % ", ".join(sorted(PLATFORMS)))
    if not shutil.which("uv") and run is _run:
        raise BundleError("`uv` must be on PATH on this machine (it resolves the dependency versions)")
    abi = "cp" + python_version.replace(".", "")
    pyproject = os.path.join(project_dir, "pyproject.toml")
    if not os.path.isfile(pyproject):
        raise BundleError("no pyproject.toml in %s" % project_dir)
    with tempfile.TemporaryDirectory(prefix="talkdisk-bundle-") as work:
        reqs = os.path.join(work, "requirements.txt")
        wheels = os.path.join(work, "wheels")
        os.makedirs(wheels)
        cmd = ["uv", "pip", "compile", pyproject, "--python-platform", PLATFORMS[platform],
               "--python-version", python_version, "--no-header", "--no-annotate", "-o", reqs]
        for extra in EXTRAS:
            cmd += ["--extra", extra]
        run(cmd)
        run(_pip_cmd(run) + ["download", "--only-binary=:all:", "--no-deps"]
            + [x for p in PIP_PLATFORMS[platform] for x in ("--platform", p)]
            + ["--python-version", python_version, "--implementation", "cp", "--abi", abi, "--abi", "abi3",
               "-r", reqs, "-d", wheels])
        names = sorted(os.listdir(wheels))
        if not names or not all(n.endswith(".whl") for n in names):
            raise BundleError("expected only .whl files from the download, got: %s" % (", ".join(names) or "nothing"))
        shutil.copy(reqs, os.path.join(wheels, "requirements.txt"))

        version = tu._agent_version(project_dir)
        built = tc.utcnow_iso()
        top = "talkdisk-agent"
        files = {}   # path inside the zip (under top/) -> source path or bytes
        for name in tu.PACKAGE_FILES + EXTRA_CODE:
            src = tu.target(project_dir, name)
            if os.path.isfile(src):
                files[("src/" + name) if name not in tu.DEPS_FILES else name] = src
        for name in EXTRA_TOP:
            if os.path.isfile(os.path.join(project_dir, name)):
                files[name] = os.path.join(project_dir, name)
        for n in names + ["requirements.txt"]:
            files["wheels/" + n] = os.path.join(wheels, n)
        major, minor = python_version.split(".")
        files["install.cmd"] = INSTALL_CMD.replace("PYMAJOR", major).replace("PYMINOR", minor) \
            .replace("PYVERSION", python_version).replace("\n", "\r\n").encode()
        files["INSTALL.txt"] = INSTALL_TXT.replace("PYVERSION", python_version).replace("PLATFORM", platform) \
            .replace("AGENTVERSION", version).replace("BUILT", built).replace("\n", "\r\n").encode()
        sums = []
        for arc in sorted(files):
            v = files[arc]
            sums.append("%s  %s" % (hashlib.sha256(v).hexdigest() if isinstance(v, bytes) else _sha256_file(v), arc))
        files["SHA256SUMS.txt"] = ("\n".join(sums) + "\n").encode()

        os.makedirs(out_dir, exist_ok=True)
        final = os.path.join(out_dir, "talkdisk-bundle-%s-%s-%s.zip" % (version, abi, platform))
        tmp = final + ".part"
        with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as z:
            for arc in sorted(files):
                v = files[arc]
                if isinstance(v, bytes):
                    z.writestr("%s/%s" % (top, arc), v)
                else:
                    z.write(v, "%s/%s" % (top, arc))
        os.replace(tmp, final)
    return {"path": final, "sha256": _sha256_file(final), "size_mb": round(os.path.getsize(final) / 1e6, 1),
            "agent_version": version, "python": python_version, "platform": platform,
            "wheels": names, "files": len(files)}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", help="shared folder (or env %s); the bundle goes to <root>/%s" % (tc.ROOT_ENV, BUNDLES))
    ap.add_argument("--out", help="write here instead of <root>/%s" % BUNDLES)
    ap.add_argument("--python", default="3.12", help="PROD's Python minor version (default 3.12)")
    ap.add_argument("--platform", default="win_amd64", choices=sorted(PLATFORMS))
    ap.add_argument("--project", default=tc.PROJECT_DIR)
    a = ap.parse_args(argv)
    out = a.out or os.path.join(tc.resolve_root(a.root), BUNDLES)
    try:
        res = build_bundle(a.project, out, a.python, a.platform)
    except BundleError as exc:
        print("ERROR: %s" % exc, file=sys.stderr)
        return 1
    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
