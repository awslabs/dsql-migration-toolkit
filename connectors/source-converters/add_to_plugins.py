#!/usr/bin/env python3
"""Build this module (Maven, with its tests) and put its jar into both source plugin ZIPs.

Run it only after a change of this module: another JDK or Maven gives another jar for the same
sources. The jar is appended as the last entry, beside Debezium's own jars, or replaces the one of
the last run. No byte before it changes, so the repository does not grow by another copy of the
ZIPs. A deployed CDC stack takes the new ZIPs only when PLUGIN_VERSION in
src/dsql_migrator/core/s3_provision.py is raised too.
"""
import hashlib
import io
import subprocess
import zipfile
from pathlib import Path

MODULE = Path(__file__).resolve().parent
PLUGINS = [
    MODULE.parent / "plugins" / name
    for name in ("debezium-mysql-plugin.zip", "debezium-postgres-plugin.zip")
]
JAR = "dsql-source-converters.jar"
SOURCES_HASH = "META-INF/dsql-source-converters.sha256"


def sources_sha256(root: Path = MODULE / "src/main/java") -> str:
    digest = hashlib.sha256()
    for name in sorted(path.relative_to(root).as_posix() for path in root.rglob("*.java")):
        digest.update(name.encode() + b"\0" + (root / name).read_bytes() + b"\0")
    return digest.hexdigest()


def _entry(name: str) -> zipfile.ZipInfo:
    """A stored entry without the time and the machine it was written on."""
    entry = zipfile.ZipInfo(name, (2026, 1, 1, 0, 0, 0))
    entry.external_attr = 0o644 << 16
    entry.create_system = 3
    return entry


def plugin_jar(built: Path) -> bytes:
    """Maven's jar, not compressed (Git then stores only what a rebuild changes), with the hash
    of its sources, by which a test finds a jar that is older than they are."""
    out = io.BytesIO()
    with zipfile.ZipFile(built) as source, zipfile.ZipFile(out, "w") as jar:
        for name in source.namelist():
            if not name.endswith("/"):
                jar.writestr(_entry(name), source.read(name))
        jar.writestr(_entry(SOURCES_HASH), sources_sha256() + "\n")
    return out.getvalue()


def put(plugin: Path, jar: bytes) -> None:
    """``jar`` as the last entry of ``plugin``."""
    with zipfile.ZipFile(plugin, "a") as bundle:
        folder = next(n for n in bundle.namelist() if "/debezium-api-" in n).rpartition("/")[0]
        name = f"{folder}/{JAR}"
        if name in bundle.namelist():
            old = bundle.infolist()[-1]
            if old.filename != name:
                raise SystemExit(f"{plugin.name}: {JAR} is not the last entry")
            # zipfile cannot replace an entry: write the new one where the old one starts.
            bundle.filelist.remove(old)
            del bundle.NameToInfo[name]
            bundle.start_dir = old.header_offset
        bundle.writestr(_entry(name), jar)


def main() -> None:
    subprocess.run(["mvn", "-B", "-q", "clean", "package"], cwd=MODULE, check=True)
    jar = plugin_jar(MODULE / "target" / JAR)
    for plugin in PLUGINS:
        put(plugin, jar)
        print(f"{plugin.name}: {hashlib.sha256(plugin.read_bytes()).hexdigest()}")


if __name__ == "__main__":
    main()
