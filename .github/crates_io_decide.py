"""crates.io への公開可否・応答解釈・checksum 照合の純粋関数群。

標準ライブラリだけを使う（publish ジョブで pip install をしない）。
"""

import json
import re
from dataclasses import dataclass

CRATE = "event-store-adapter-rs"
RELEASE = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
SEMVER = re.compile(
    r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
    r"(?:-((?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(?:\.(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
)
SHA256 = re.compile(r"[0-9a-f]{64}")


class Stop(Exception):
    """止まる（公開しない、または確認が通らない）。理由を ::error:: で書いて終了コード 1。"""


def version_key(version):
    """semver の優先順位のキー（build metadata は無視）。版でなければ None。"""
    match = SEMVER.fullmatch(version or "")
    if not match:
        return None
    core = tuple(int(part) for part in match.groups()[:3])
    if match.group(4) is None:
        return core + (1, ())
    return core + (
        0,
        tuple(
            (0, int(part)) if part.isdigit() else (1, part)
            for part in match.group(4).split(".")
        ),
    )


def latest_release_tag(ls_remote):
    """`git ls-remote --tags` の出力から、最大の正式版のタグ（vX.Y.Z）。無ければ None。"""
    best = None
    for line in ls_remote.splitlines():
        if "\t" not in line:
            continue
        name = line.split("\t", 1)[1].removeprefix("refs/tags/").removesuffix("^{}")
        if name.startswith("v") and RELEASE.fullmatch(name[1:]):
            key = version_key(name[1:])
            if best is None or key > best[0]:
                best = (key, name)
    return best[1] if best else None


@dataclass(frozen=True)
class Response:
    """照会の結果。code が None なら照会の失敗（接続、時間切れ、本文の途中の切断）。"""

    code: object
    body: bytes = b""


def parse_json(response, what):
    try:
        return json.loads(response.body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as error:
        raise Stop(f"could not read {what}: the body is not JSON ({error})") from error


def read_version(response):
    """`GET /api/v1/crates/<名前>/<版>` の結果。404 なら None、200 なら version の辞書、ほかは Stop。"""
    if response.code == 404:
        return None
    if response.code != 200:
        raise Stop(
            f"could not read the version from crates.io (status {response.code}); re-run the job"
        )
    body = parse_json(response, "the version from crates.io")
    version = body.get("version") if isinstance(body, dict) else None
    if not isinstance(version, dict) or not isinstance(version.get("num"), str):
        raise Stop("could not read the version from crates.io: the body has no version")
    return version


def read_max_version(response):
    """`GET /api/v1/crates/<名前>/versions?per_page=1&sort=semver` の先頭の版（取り下げを含む）。版が無ければ None。"""
    if response.code != 200:
        raise Stop(
            f"could not read the versions from crates.io (status {response.code}); re-run the job"
        )
    body = parse_json(response, "the versions from crates.io")
    versions = body.get("versions") if isinstance(body, dict) else None
    if not isinstance(versions, list):
        raise Stop(
            "could not read the versions from crates.io: the body has no versions"
        )
    if not versions:
        return None
    number = versions[0].get("num") if isinstance(versions[0], dict) else None
    if version_key(number) is None:
        raise Stop(
            f"could not read the versions from crates.io: {number!r} is not a version"
        )
    return number


def decide_precheck(version, sha, repository, existing, max_version, latest_tag):
    """precheck の判定（P19）。existing は read_version の結果、max_version は read_max_version の結果。"""
    if not RELEASE.fullmatch(version):
        raise Stop(f"{version!r} is not a release version (X.Y.Z)")
    if existing is not None:
        if existing.get("num") != version:
            raise Stop(
                f"crates.io returned the version {existing.get('num')!r} for {version}"
            )
        if existing.get("yanked") is not False:
            raise Stop(
                f"{CRATE} {version} is on crates.io but yanked; a person decides what to do"
            )
        trust = existing.get("trustpub_data")
        if not (
            isinstance(trust, dict)
            and trust.get("provider") == "github"
            and trust.get("repository") == repository
            and trust.get("sha") == sha
        ):
            raise Stop(
                f"{CRATE} {version} is on crates.io, but not published by trusted publishing from "
                f"{repository} at {sha} (trustpub_data: {trust!r}); a person decides what to do"
            )
        return "published"
    if max_version is not None and version_key(max_version) >= version_key(version):
        raise Stop(
            f"crates.io already has {CRATE} {max_version}, which is not lower than {version}"
        )
    if latest_tag != f"v{version}":
        raise Stop(
            f"v{version} is not the latest release tag (the latest is {latest_tag})"
        )
    return "publish"


def index_versions(response):
    """sparse index の応答を {版: cksum} にする。200 でなければ None（まだ無い、または照会の失敗。待って読み直す）。"""
    if response.code != 200:
        return None
    found = {}
    for line in response.body.decode("utf-8", errors="replace").splitlines():
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if isinstance(entry, dict) and isinstance(entry.get("vers"), str):
            found[entry["vers"]] = entry.get("cksum")
    return found


def check_checksums(version, sha256, index_cksum, api_checksum):
    """--sha256 の照合（P20、I19）。違えば Stop。"""
    if index_cksum != sha256:
        raise Stop(
            f"the sparse index has the checksum {index_cksum!r} for {version}, "
            f"but the verified crate has {sha256}; do not create the GitHub release"
        )
    if api_checksum != sha256:
        raise Stop(
            f"crates.io has the checksum {api_checksum!r} for {version}, "
            f"but the verified crate has {sha256}; do not create the GitHub release"
        )
