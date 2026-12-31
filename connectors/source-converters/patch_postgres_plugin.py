#!/usr/bin/env python3
"""Put the PostgreSQL JDBC driver of pom.xml into the PostgreSQL source plugin ZIP, and change the
two classes of Debezium 2.7.4 that need it.

Debezium 2.7.4 was made for driver 42.6. Three things changed in 42.7:

- The driver tells PostgreSQL by itself that it has received the changes up to the server's last
  position. That can include a commit that is not in Kafka yet, and PostgreSQL does not send it
  again after a restart: the row is lost. Debezium 3.2 and later turn this off. So does this script.
- The driver's metadata names the database, so Debezium calls a table ``db.schema.table``. It then
  does not find the table when it takes a snapshot, and PostgresValueConverter does not find its
  columns. This script leaves the name out where Debezium lists tables and where it reads columns.
- The driver does not set ``extra_float_digits`` any more, so a source that sets it to 0 or less
  sends rounded float values. This script asks for 3, as driver 42.6 did.

Run it only to change the driver or these classes. It needs Maven, and JDK 21 in JAVA_HOME: it first
compiles Debezium's own sources, and stops when that does not give the classes in the plugin, byte
by byte. The changes below are then the only difference. No test starts a connector: do that for each
``snapshot.mode`` that the tool uses (``initial``, ``never``). A deployed CDC stack takes the new
ZIP only when PLUGIN_VERSION in src/dsql_migrator/core/s3_provision.py is raised too.
"""
import copy
import hashlib
import io
import os
import re
import subprocess
import tempfile
import urllib.request
import zipfile
from pathlib import Path

from add_to_plugins import MODULE, _entry

PLUGIN = MODULE.parent / "plugins" / "debezium-postgres-plugin.zip"
FOLDER = "debezium-connector-postgres"
DEBEZIUM = "debezium-connector-postgres-2.7.4.Final"
MAVEN = "https://repo1.maven.org/maven2"
SHA256 = {
    "postgresql-42.7.15.jar":
        "9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881",
    f"{DEBEZIUM}.jar":
        "2b1096239bc616c64a3842a9542541702762198bb9c259a14f7c786fd2cfe3d2",
    f"{DEBEZIUM}-sources.jar":
        "76ce9630b5bb7ed9308a19a4df8b17c8a8600f93975b7f72cc0db20bea4b8e43",
}
PACKAGE = "io/debezium/connector/postgresql/connection"
# {class: [(Debezium's text, ours)]}
CHANGES = {
    "PostgresReplicationConnection": [(
        "                .withStartPosition(lsn.asLogSequenceNumber())\n",
        "                .withStartPosition(lsn.asLogSequenceNumber())\n"
        "                .withAutomaticFlush(false)\n",
    )],
    "PostgresConnection": [(
        '                .with("ApplicationName", connectionUsage)\n',
        '                .with("ApplicationName", connectionUsage)\n'
        '                .withDefault("options", "-c extra_float_digits=3")\n',
    ), (
        "    @Override\n    public String quotedColumnIdString(",
        """\
    @Override
    protected String resolveCatalogName(String catalogName) {
        return null;
    }

    @Override
    public Set<TableId> readTableNames(String databaseCatalog, String schemaNamePattern, String tableNamePattern,
                                       String[] tableTypes)
            throws SQLException {
        return super.readTableNames(databaseCatalog, schemaNamePattern, tableNamePattern, tableTypes).stream()
                .map(id -> createTableId(null, id.schema(), id.table()))
                .collect(Collectors.toSet());
    }

    @Override
    public String quotedColumnIdString(""",
    )],
}
NOTICE = "META-INF/dsql-migration-toolkit-changes.txt"
NOTICE_TEXT = """\
The DSQL Migration Toolkit changed two classes of this jar, for PostgreSQL JDBC driver 42.7:
- io.debezium.connector.postgresql.connection.PostgresReplicationConnection:
  startPgReplicationStream calls withAutomaticFlush(false).
- io.debezium.connector.postgresql.connection.PostgresConnection:
  addDefaultSettings asks PostgreSQL for extra_float_digits=3; resolveCatalogName returns null, and
  readTableNames leaves out the name of the database.
Everything else is Debezium 2.7.4.Final. connectors/source-converters/patch_postgres_plugin.py makes
this jar.
"""


def driver() -> str:
    """The file name of the driver that pom.xml names."""
    pom = (MODULE / "pom.xml").read_text(encoding="utf-8")
    return f"postgresql-{re.search(r'<postgresql.version>(.+?)<', pom)[1]}.jar"


def download(path: str) -> bytes:
    with urllib.request.urlopen(f"{MAVEN}/{path}", timeout=60) as response:  # noqa: S310
        data = response.read()
    name = path.rpartition("/")[2]
    if hashlib.sha256(data).hexdigest() != SHA256[name]:
        raise SystemExit(f"{name}: not the file whose SHA-256 is in this script")
    return data


def rewrite(old: bytes, new: "dict[str, tuple[str, bytes]]") -> bytes:
    """``old`` with each entry in ``new`` replaced by ``(name, data)``. No byte of the other
    entries changes, so that Git stores little for a new version of a ZIP."""
    out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(old)) as source, zipfile.ZipFile(out, "w") as made:
        entries = sorted(source.infolist(), key=lambda entry: entry.header_offset)
        ends = [entry.header_offset for entry in entries[1:]] + [source.start_dir]
        for entry, end in zip(entries, ends):
            if entry.filename in new:
                name, data = new.pop(entry.filename)
                made.writestr(_entry(name), data)
                continue
            kept = copy.copy(entry)
            kept.header_offset = made.start_dir
            made.fp.seek(made.start_dir)
            made.fp.write(old[entry.header_offset:end])
            made.start_dir = made.fp.tell()
            made.filelist.append(kept)
            made.NameToInfo[kept.filename] = kept
            made._didModify = True
        for name, data in new.values():
            made.writestr(_entry(name), data)
    return out.getvalue()


def compiled(sources: "dict[str, str]", classpath: str) -> "dict[str, bytes]":
    """The class files of ``{class: Java source}``, with the compiler options Debezium uses."""
    javac = Path(os.environ["JAVA_HOME"]) / "bin/javac"
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder, "src", PACKAGE)
        root.mkdir(parents=True)
        for name, text in sources.items():
            (root / f"{name}.java").write_text(text, encoding="utf-8")
        made = Path(folder, "classes")
        subprocess.run(
            [str(javac), "-nowarn", "-g", "--release", "11", "-proc:none", "-cp", classpath,
             "-d", str(made), *map(str, sorted(root.glob("*.java")))],
            check=True,
        )
        return {p.relative_to(made).as_posix(): p.read_bytes() for p in made.rglob("*.class")}


def patched(debezium: bytes, sources: bytes, folder: Path) -> bytes:
    """Debezium's jar with CHANGES. ``folder`` holds the other jars of the plugin and its own."""
    listing = folder / "classpath"
    subprocess.run(
        ["mvn", "-B", "-q", "dependency:build-classpath", f"-Dmdep.outputFile={listing}"],
        cwd=MODULE, check=True,
    )
    classpath = os.pathsep.join([*map(str, sorted(folder.glob("*.jar"))), listing.read_text()])
    with zipfile.ZipFile(io.BytesIO(sources)) as jar:
        theirs = {name: jar.read(f"{PACKAGE}/{name}.java").decode() for name in CHANGES}
    ours = {}
    for name, changes in CHANGES.items():
        ours[name] = theirs[name]
        for before, after in changes:
            if ours[name].count(before) != 1:
                raise SystemExit(f"{name}: the text to change is not there once")
            ours[name] = ours[name].replace(before, after)
    with zipfile.ZipFile(io.BytesIO(debezium)) as jar:
        different = [n for n, data in compiled(theirs, classpath).items() if jar.read(n) != data]
    if different:
        raise SystemExit(f"this JDK does not give Debezium's own classes: {different}")
    new = {name: (name, data) for name, data in compiled(ours, classpath).items()}
    return rewrite(debezium, {**new, NOTICE: (NOTICE, NOTICE_TEXT.encode())})


def main() -> None:
    version = driver().removeprefix("postgresql-").removesuffix(".jar")
    pgjdbc = download(f"org/postgresql/postgresql/{version}/{driver()}")
    release = DEBEZIUM.removeprefix(f"{FOLDER}-")
    base = f"io/debezium/{FOLDER}/{release}/{DEBEZIUM}"
    debezium, sources = download(f"{base}.jar"), download(f"{base}-sources.jar")
    old = PLUGIN.read_bytes()
    with tempfile.TemporaryDirectory() as folder:
        with zipfile.ZipFile(io.BytesIO(old)) as plugin:
            names = plugin.namelist()
            for name in names:
                if "/protobuf-java-" in name:
                    Path(folder, Path(name).name).write_bytes(plugin.read(name))
        Path(folder, driver()).write_bytes(pgjdbc)
        Path(folder, f"{DEBEZIUM}.jar").write_bytes(debezium)
        jar = patched(debezium, sources, Path(folder))
    (before,) = [name for name in names if "/postgresql-" in name]
    (connector,) = [name for name in names if f"/{FOLDER}-" in name]
    if connector != f"{FOLDER}/{DEBEZIUM}.jar":
        raise SystemExit(f"the plugin holds {connector}, and this script changes {DEBEZIUM}.jar")
    new = {before: (f"{FOLDER}/{driver()}", pgjdbc), connector: (connector, jar)}
    PLUGIN.write_bytes(rewrite(old, new))
    print(f"{PLUGIN.name}: {hashlib.sha256(PLUGIN.read_bytes()).hexdigest()}")


if __name__ == "__main__":
    main()
