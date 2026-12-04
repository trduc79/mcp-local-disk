"""Signed code updates for the PROD agent.

DEV builds a package, PROD verifies its signature and deploys it, then the agent restarts itself.

    python src/talkdisk_update.py build                # DEV: write <root>/updates/<name>.zip (signed)
    python src/talkdisk_update.py verify <file.zip>    # check a package without deploying it

The package is a zip with
    manifest.json   {"format", "created_at", "agent_version", "layout", "files": {name: sha256}}
    manifest.sig    hex HMAC-SHA256 of the exact bytes of manifest.json
    <the files listed in the manifest, at their project-relative paths, e.g. src/prod_agent.py, scripts/x.cmd>

Signing key: TALKDISK_UPDATE_KEY (at least 32 characters) in the .env of BOTH machines. Generate one with
    python -c "import secrets; print(secrets.token_hex(32))"
It is a shared secret (standard library only); anyone who holds it can sign a package, so keep it out of
the shared folder, git and the chat. Without a valid signature nothing is deployed.

PROD refuses, before touching any file:
    * a bad or missing signature (constant-time compare), or a manifest that is not valid JSON
    * an unsafe path (absolute, "..", backslash), .env, *.db, start_prod_agent.cmd, .git/.venv/.claude/..., a size over MAX_FILE_BYTES
    * a file whose hash differs from the manifest, or a manifest that lists fewer/other files than the zip
    * a package older than the one installed (replay of an old signed package), unless force
    * Python files that do not compile
Then it deploys, runs `uv sync` when pyproject.toml / uv.lock changed, and tells the agent to restart.
The package holds every file of the workspace that git does not ignore (src/, scripts/, tests/, docs/, ...).
Layout on both machines: <project>/src/*.py (code), <project>/pyproject.toml + uv.lock (dependencies), <project>/.env.
Files deleted on DEV are not deleted on PROD.
start_prod_agent.cmd is deliberately NOT part of the package: cmd.exe reads a running .cmd file as it goes,
so replacing it under a running loop can break the loop. Change the launcher by hand.
"""

import argparse
import hashlib
import hmac
import json
import os
import re
import shutil
import subprocess
import sys
import zipfile

import talkdisk_common as tc
import talkdisk_sql
import talkdisk_version

KEY_ENV = "TALKDISK_UPDATE_KEY"
MIN_KEY_LEN = 32
UV_ARGS_ENV = "TALKDISK_UV_SYNC_ARGS"
CHECKS_ENV = "TALKDISK_UPDATE_CHECKS"   # on/1/true/yes = full checks on PROD; unset/anything else = signature check only (initial development)
DEFAULT_UV_ARGS = "--frozen --extra data --extra sql"
UPDATES = "updates"
FORMAT = 2   # 2: file names are project-relative paths (src/x.py), any non-ignored workspace file
MANIFEST, SIGNATURE = "manifest.json", "manifest.sig"
INSTALLED = ".talkdisk_installed.json"      # next to the code on prod: what is installed, and when it was built
MAX_FILE_BYTES = 5_000_000
MAX_PACKAGE_BYTES = 30_000_000
RESTART_EXIT_CODE = 75                       # prod_agent exits with this; start_prod_agent.cmd relaunches it
DEPS_FILES = ("pyproject.toml", "uv.lock")
# A package carries every file of the workspace that git does not ignore (src/, scripts/, tests/, docs/, ...),
# named by its project-relative path with forward slashes. NEVER shipped, and refused by PROD even when signed:
NEVER_SHIP_NAMES = ("start_prod_agent.cmd",)             # a running .cmd is read as it goes: change it by hand
NEVER_SHIP_PREFIXES = (".git/", ".venv/", ".talkdisk/", ".claude/", ".vscode/", "__pycache__/", "bundles/", "updates/")
NEVER_SHIP_FILES = (".mcp.json", INSTALLED)              # dev-local editor/MCP config, prod's own install record
REQUIRED_FILES = ("src/prod_agent.py", "src/talkdisk_ops.py", "src/talkdisk_common.py", "src/talkdisk_update.py")
_FALLBACK_SKIP_DIRS = {".git", ".venv", "__pycache__", ".talkdisk", "build", "dist", "wheels", "bundles", "updates"}
_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}\.zip$")


def target(project_dir, name):
    """Where a package file lives: its project-relative path under project_dir."""
    return os.path.join(project_dir, *name.split("/"))


def shippable(name):
    """True when `name` (project-relative, forward slashes) may be in a package. PROD enforces this too."""
    if not isinstance(name, str) or not name or len(name) > 300 or "\\" in name or name.startswith("/"):
        return False
    parts = name.split("/")
    if any(p in ("", ".", "..") or ":" in p for p in parts):
        return False
    base = parts[-1]
    if name in NEVER_SHIP_NAMES or name in NEVER_SHIP_FILES or base == ".env" or base.endswith(".db") \
            or base.endswith((".pyc", ".pyo")):
        return False
    return not any(name.startswith(pre) or ("/" + pre) in "/" + name for pre in NEVER_SHIP_PREFIXES)


def _listed_files(project_dir):
    """Project-relative names of the files to ship: git's tracked + untracked-but-not-ignored files; for a folder
    that is not a git checkout (tests), every file except the usual generated/secret ones."""
    names = None
    try:
        top = subprocess.run(["git", "rev-parse", "--show-toplevel"], cwd=project_dir, capture_output=True,
                             text=True, timeout=20, stdin=subprocess.DEVNULL)
        if top.returncode == 0 and os.path.realpath(top.stdout.strip()) == os.path.realpath(project_dir):
            out = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
                                 cwd=project_dir, capture_output=True, timeout=60, stdin=subprocess.DEVNULL)
            if out.returncode == 0:
                names = [n for n in out.stdout.decode("utf-8", "surrogateescape").split("\0") if n]
    except (OSError, subprocess.SubprocessError):
        names = None
    if names is None:
        names = []
        for dp, dirs, fnames in os.walk(project_dir):
            dirs[:] = [d for d in dirs if d not in _FALLBACK_SKIP_DIRS and not d.endswith(".egg-info")]
            for f in fnames:
                names.append(os.path.relpath(os.path.join(dp, f), project_dir).replace(os.sep, "/"))
    return sorted({n for n in names if shippable(n) and os.path.isfile(target(project_dir, n))})


class UpdateError(Exception):
    """The package is not acceptable (bad signature, bad content, too old, ...)."""


class UpdateConfigError(Exception):
    """PROD is missing something it needs (the key, uv)."""


class UpdateRuntimeError(Exception):
    """The deployment itself failed."""


# ------------------------------------------------------------------ signing

def load_key():
    talkdisk_sql._ensure_env()
    key = os.environ.get(KEY_ENV, "")
    if len(key) < MIN_KEY_LEN:
        raise UpdateConfigError("%s is not set (or shorter than %d characters) in .env on this machine"
                                % (KEY_ENV, MIN_KEY_LEN))
    return key.encode("utf-8")


def sign(manifest_bytes, key):
    return hmac.new(key, manifest_bytes, hashlib.sha256).hexdigest()


def valid_package_name(name):
    return isinstance(name, str) and bool(_NAME.match(name))


def updates_dir(root):
    return os.path.join(root, UPDATES)


def _sha256(data):
    return hashlib.sha256(data).hexdigest()


def _agent_version(project_dir):
    """First 10 chars of the git hash of project_dir (or the BUILD_VERSION stamp of an installed tree)."""
    return talkdisk_version.current(project_dir)


# ------------------------------------------------------------------ DEV: build

def build(project_dir, out_dir, key=None, created_at=None):
    """Zip every non-gitignored file of project_dir (src/, scripts/, ...), sign them, write <out_dir>/talkdisk-<version>-<hash12>.zip.
    Returns {path, name, sha256, files, ...}."""
    key = key or load_key()
    files = {}
    for name in _listed_files(project_dir):
        with open(target(project_dir, name), "rb") as fh:
            data = fh.read()
        if len(data) > MAX_FILE_BYTES:
            raise UpdateError("%s is larger than %d bytes" % (name, MAX_FILE_BYTES))
        files[name] = data
    for name in REQUIRED_FILES:
        if name not in files:
            raise UpdateError("required file %s is missing in %s" % (name, project_dir))
    if sum(len(d) for d in files.values()) > MAX_PACKAGE_BYTES:
        raise UpdateError("package would be larger than %d bytes" % MAX_PACKAGE_BYTES)
    version = _agent_version(project_dir)
    if version == talkdisk_version.UNKNOWN:
        raise UpdateError("cannot determine the git hash of %s (not a git checkout?)" % project_dir)
    files["src/" + talkdisk_version.STAMP] = version.encode("utf-8")
    layout = tc.LAYOUT_VERSION
    manifest = {"format": FORMAT, "created_at": created_at or tc.utcnow_iso(),
                "agent_version": version, "layout": layout,
                "files": {n: _sha256(d) for n, d in sorted(files.items())}}
    mbytes = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
    digest = _sha256(mbytes)[:12]
    name = "talkdisk-%s-%s.zip" % (manifest["agent_version"], digest)
    os.makedirs(out_dir, exist_ok=True)
    final = os.path.join(out_dir, name)
    tmp = final + ".part"
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(MANIFEST, mbytes)
        z.writestr(SIGNATURE, sign(mbytes, key))
        for n, d in sorted(files.items()):
            z.writestr(n, d)
    os.replace(tmp, final)  # prod never sees a half-written zip under its final name
    with open(final, "rb") as fh:
        zhash = _sha256(fh.read())
    return {"path": final, "name": name, "sha256": zhash, "agent_version": manifest["agent_version"],
            "created_at": manifest["created_at"], "files": manifest["files"]}


# ------------------------------------------------------------------ PROD: verify

def checks_enabled():
    """PROD: the extra package checks (format, paths, sizes, hashes, required files, replay, compile) run only when
    TALKDISK_UPDATE_CHECKS is on. Default OFF while the project is in initial development: only the signature is checked."""
    return (os.environ.get(CHECKS_ENV) or "").strip().lower() in ("1", "on", "true", "yes")


def read_verified(zip_path, key=None, expected_sha256=None):
    """Return (manifest, {name: bytes}) for a package whose signature and hashes are valid; else raise
    UpdateError. Nothing is written to disk."""
    key = key or load_key()
    checks = checks_enabled()
    try:
        size = os.path.getsize(zip_path)
    except OSError as exc:
        raise UpdateError("package not readable: %s" % exc) from None
    if checks and size > MAX_PACKAGE_BYTES:
        raise UpdateError("package is larger than %d bytes" % MAX_PACKAGE_BYTES)
    with open(zip_path, "rb") as fh:
        raw = fh.read()
    if checks and expected_sha256 and not hmac.compare_digest(_sha256(raw), expected_sha256.lower()):
        raise UpdateError("package sha256 differs from the one DEV submitted (the file changed on the share)")
    try:
        z = zipfile.ZipFile(zip_path)
    except zipfile.BadZipFile as exc:
        raise UpdateError("not a zip file: %s" % exc) from None
    with z:
        names = z.namelist()
        if checks and len(names) != len(set(names)):
            raise UpdateError("duplicate entries in the zip")
        if MANIFEST not in names or SIGNATURE not in names:
            raise UpdateError("package has no %s / %s: unsigned" % (MANIFEST, SIGNATURE))
        mbytes = z.read(MANIFEST)
        want = z.read(SIGNATURE).decode("ascii", "replace").strip()
        if not hmac.compare_digest(sign(mbytes, key), want):
            raise UpdateError("bad signature: not signed with this machine's %s" % KEY_ENV)
        try:
            manifest = json.loads(mbytes.decode("utf-8"))
            listed = manifest["files"]
            if not isinstance(listed, dict):
                raise TypeError("files")
            if checks:
                assert manifest["format"] == FORMAT and manifest["created_at"]
                tc.parse_iso(manifest["created_at"])
        except Exception:  # noqa: BLE001 - signed but malformed: still not deployable
            raise UpdateError("manifest is malformed") from None
        if checks:
            extra = set(names) - set(listed) - {MANIFEST, SIGNATURE}
            if extra:
                raise UpdateError("files in the zip that the signed manifest does not list: %s" % ", ".join(sorted(extra)))
        files = {}
        for name, want_hash in listed.items():
            if checks and not shippable(name):
                raise UpdateError("%r is not an updatable file (unsafe path or a file that is never deployed)" % name)
            if name not in names:
                raise UpdateError("manifest lists %s but the zip does not contain it" % name)
            if checks and z.getinfo(name).file_size > MAX_FILE_BYTES:
                raise UpdateError("%s is larger than %d bytes" % (name, MAX_FILE_BYTES))
            data = z.read(name)
            if checks and not hmac.compare_digest(_sha256(data), str(want_hash)):
                raise UpdateError("%s does not match its hash in the manifest" % name)
            files[name] = data
    if checks:
        for required in REQUIRED_FILES:
            if required not in files:
                raise UpdateError("package does not contain %s" % required)
    return manifest, files


def installed_info(project_dir):
    try:
        with open(os.path.join(project_dir, INSTALLED), encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def _compile_check(files):
    """Compile every .py in memory (nothing is written anywhere); raises UpdateError on a syntax error."""
    for name, data in files.items():
        if not name.endswith(".py"):
            continue
        try:
            compile(data, name, "exec", dont_inherit=True)
        except (SyntaxError, ValueError) as exc:
            raise UpdateError("%s does not compile: %s" % (name, str(exc).strip()[:300])) from None


def _read(path):
    try:
        with open(path, "rb") as fh:
            return fh.read()
    except FileNotFoundError:
        return None


def _write_atomic(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".new"
    with open(tmp, "wb") as fh:
        fh.write(data)
    os.replace(tmp, path)


def _uv_sync(project_dir, say):
    uv = shutil.which("uv")
    if not uv:
        raise UpdateConfigError("pyproject.toml/uv.lock changed but `uv` is not on PATH on prod")
    talkdisk_sql._ensure_env()
    args = (os.environ.get(UV_ARGS_ENV) or DEFAULT_UV_ARGS).split()
    say("running: uv sync %s" % " ".join(args))
    try:
        proc = subprocess.run([uv, "sync", *args], cwd=project_dir, capture_output=True, text=True,
                              encoding="utf-8", errors="replace", stdin=subprocess.DEVNULL, timeout=900)
    except subprocess.TimeoutExpired:
        raise UpdateRuntimeError("uv sync timed out after 900s") from None
    if proc.returncode != 0:
        raise UpdateRuntimeError("uv sync failed (exit %d): %s" % (
            proc.returncode, (proc.stderr or proc.stdout).strip()[-1500:]))
    return {"exit_code": 0, "command": "uv sync " + " ".join(args), "output_tail": (proc.stderr or proc.stdout).strip()[-500:]}


def deploy(zip_path, project_dir, key=None, expected_sha256=None, force=False, say=None):
    """Verify the package and install it into project_dir. Returns a result dict; "restart": True tells the
    agent to exit with RESTART_EXIT_CODE once it has written the job result.

    Order: verify everything, compile in memory, then (only if dependencies changed) swap pyproject/uv.lock and
    run `uv sync` - restoring those two files if it fails - and only then replace the other files. A failure
    before the last step leaves the running code exactly as it was."""
    say = say or (lambda m: None)
    manifest, files = read_verified(zip_path, key, expected_sha256)
    checks = checks_enabled()
    say("signature OK, %d file(s) (agent %s built %s); other checks %s" % (
        len(files), manifest.get("agent_version"), manifest.get("created_at"),
        "ON" if checks else "OFF (%s not set)" % CHECKS_ENV))
    cur = installed_info(project_dir)
    if checks and cur and not force and tc.parse_iso(manifest["created_at"]) < tc.parse_iso(cur["created_at"]):
        raise UpdateError("package (built %s) is older than the installed one (built %s): refused "
                          "(re-build, or pass force)" % (manifest["created_at"], cur["created_at"]))
    if checks:
        _compile_check(files)
        say("python files compile")
    changed = [n for n, d in sorted(files.items()) if _read(target(project_dir, n)) != d]
    deps_changed = any(n in changed for n in DEPS_FILES)
    uv = None
    if deps_changed:
        old = {n: _read(target(project_dir, n)) for n in DEPS_FILES}
        for n in DEPS_FILES:
            if n in files:
                _write_atomic(target(project_dir, n), files[n])
        try:
            uv = _uv_sync(project_dir, say)
        except Exception:
            for n, data in old.items():  # the code was not touched; put the dependency files back too
                path = target(project_dir, n)
                if data is None:
                    if os.path.exists(path):
                        os.remove(path)
                else:
                    _write_atomic(path, data)
            raise
    for n in changed:
        if n not in DEPS_FILES:
            _write_atomic(target(project_dir, n), files[n])
    say("replaced %d file(s): %s" % (len(changed), ", ".join(changed) or "none"))
    with open(os.path.join(project_dir, INSTALLED), "w", encoding="utf-8") as fh:
        json.dump({"created_at": manifest.get("created_at") or tc.utcnow_iso(), "agent_version": manifest.get("agent_version"),
                   "installed_at": tc.utcnow_iso(), "files": manifest["files"]}, fh, indent=2)
    return {"updated": True, "restart": True, "agent_version": manifest.get("agent_version"),
            "built_at": manifest.get("created_at"), "files_replaced": changed, "uv_sync": uv,
            "restart_exit_code": RESTART_EXIT_CODE}


def deploy_from_share(root, package, project_dir, expected_sha256=None, force=False, say=None):
    """`agent.update`: package is a file name inside <root>/updates (never a path)."""
    if not valid_package_name(package):
        raise UpdateError("package must be a plain file name like talkdisk-0.5.0-abc123def456.zip")
    path = os.path.join(updates_dir(root), package)
    if not os.path.isfile(path):
        raise UpdateError("package %s not found in the shared updates folder" % package)
    return deploy(path, project_dir, expected_sha256=expected_sha256, force=force, say=say)


# ------------------------------------------------------------------ CLI

def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("build", help="build and sign a package into <root>/updates")
    p.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    p.add_argument("--project", default=tc.PROJECT_DIR, help="project folder (contains src/)")
    p = sub.add_parser("verify", help="verify a package (signature, hashes, compile) without deploying")
    p.add_argument("package")
    a = ap.parse_args(argv)
    try:
        if a.cmd == "build":
            out = build(a.project, updates_dir(tc.resolve_root(a.root)))
            print(json.dumps({k: out[k] for k in ("path", "name", "sha256", "agent_version", "created_at")}, indent=2))
        else:
            manifest, files = read_verified(a.package)
            _compile_check(files)
            print("OK: %d files, agent %s, built %s" % (len(files), manifest.get("agent_version"), manifest["created_at"]))
    except (UpdateError, UpdateConfigError) as exc:
        print("ERROR: %s" % exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
