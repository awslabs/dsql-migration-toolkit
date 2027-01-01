# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What a failed connection tells the operator: what happened, and what to do next.

A driver's own text ("(2003, "Can't connect to MySQL server on ... (timed out)")") says
neither: a closed security group is the most common first problem, and no driver names it.
:func:`explain_source_error` maps a source driver's error to a short header and body; the
Aurora DSQL side has its own (``target_connection``), because there the cause is mostly IAM.

Pure: nothing here opens a connection. Nothing here returns a credential (Property 7): a
driver can repeat the password or a whole connection URL in its text, so every text goes
through :func:`redact_credentials` first.
"""

from __future__ import annotations

import re
from typing import Optional

from dsql_migrator.config import SecretValue
from dsql_migrator.core.models import (
    ConnectionResult,
    SourceConnectionConfig,
    SourceType,
)

# --- Credentials ------------------------------------------------------------------------------

# The user name and the password of a connection URL. Up to the LAST "@" of the line: a
# password that is pasted unencoded can hold "@", "/" and spaces.
_URL_LOGIN = re.compile(r"(://)[^\n]*@")
_VALUE = r"""(?:'(?:[^'\\]|\\.)*'?|"(?:[^"\\]|\\.)*"?|\S+)"""
_NAME = r"""(?:password|passwd|pwd|secret|access_?key|token|signature|credential)['"]?"""
# ``password=...``: a connection string, a signed URL (an IAM token is one), a config line.
_PAIR = re.compile(rf"(?i)({_NAME}\s*=\s*){_VALUE}")
# The same with a colon, as JSON and Python write it. After a colon an unquoted word is prose
# ("Error loading SSO Token: Token for ...") unless it follows "password", and MySQL's
# "(using password: YES)" says only whether one was sent.
_QUOTED_PAIR = re.compile(rf"""(?i)({_NAME}\s*:\s*)(?=['"]){_VALUE}""")
_PASSWORD_COLON = re.compile(
    rf"(?i)((?:password|passwd|pwd)\s*:\s*)(?!(?:YES|NO)\)){_VALUE}"
)


def _spellings(secret: str) -> "re.Pattern[str]":
    """``secret`` as it is, and with any of its characters percent-encoded (in a URL) or
    after a backslash (in a quoted connection string)."""
    pattern = []
    for char in secret:
        encoded = "".join(f"%{byte:02X}" for byte in char.encode("utf-8", "surrogatepass"))
        forms = [re.escape(char), f"(?i:{encoded})"]
        if char in "\\'\"":
            forms.append(re.escape(f"\\{char}"))
        elif char == " ":
            forms.append(r"\+")
        pattern.append(f"(?:{'|'.join(forms)})")
    return re.compile("".join(pattern))


def redact_credentials(text: str, secret: Optional[SecretValue] = None) -> str:
    """``text`` without ``secret`` in any spelling, and without the credentials of any
    connection URL, connection string or signed URL in it."""
    if secret is not None and secret.reveal():
        text = _spellings(secret.reveal()).sub("***", text)
    text = _URL_LOGIN.sub(r"\1***@", text)
    for pattern in (_PAIR, _QUOTED_PAIR, _PASSWORD_COLON):
        text = pattern.sub(r"\1***", text)
    return text


# --- The driver's own text --------------------------------------------------------------------

# What SQLAlchemy puts around it: the driver's class before, a link about SQLAlchemy after.
_SQLALCHEMY_FRAME = re.compile(
    r"^\((?:\w+\.)+\w+\)\s+|\s*\(Background on this error at: [^)]*\)"
)


def driver_message(exc: BaseException, secret: Optional[SecretValue] = None) -> str:
    """The driver's own words for ``exc``, without credentials and what SQLAlchemy adds."""
    driver = getattr(exc, "orig", None) or exc
    args = getattr(driver, "args", ())
    if len(args) == 2 and type(driver).__module__.startswith("pymysql"):
        # str() of a PyMySQL error is a Python tuple.
        text = f"MySQL error {args[0]}: {args[1]}"
    else:
        text = _SQLALCHEMY_FRAME.sub("", str(driver))
    return redact_credentials(text.strip(), secret) or type(exc).__name__


def failed_connection(
    explained: "Optional[tuple[str, str]]", driver_text: str, *, otherwise: str
) -> ConnectionResult:
    """The failed test: ``explained`` (header, body), or, without one, the header
    ``otherwise`` over the driver's text. ``detail`` is one line for the activity log and the
    AI panel, which show no header."""
    one_line = f"Connection failed: {' '.join(driver_text.split())}"
    if explained is None:
        return ConnectionResult(
            success=False,
            detail=one_line,
            header=otherwise,
            body=driver_text[:1].upper() + driver_text[1:],
        )
    header, body = explained
    return ConnectionResult(
        success=False,
        detail=f"{one_line} — {header}. {body}",
        header=header,
        body=body,
        driver_text=driver_text,
    )


# --- The source -------------------------------------------------------------------------------

# How PyMySQL and libpq say that the server offers no TLS and TLS was required.
_TLS_NOT_OFFERED = (
    "ssl is required but the server doesn't support it",
    "server does not support ssl, but ssl was required",
)
SOURCE_TLS_NOT_OFFERED = (
    "The source server does not offer TLS, and Require TLS is on, so the tool did not log "
    "in. Enable TLS on the source, or turn Require TLS off to connect without encryption."
)
# libpq checks the certificate under sslmode=require when it finds a root CA file.
PG_ROOT_CERT_REFUSED = (
    "The source's TLS certificate was checked against the CA file on the machine that runs "
    "this tool (~/.postgresql/root.crt, or the file PGSSLROOTCERT names) and refused. Add "
    "the source's CA certificate to that file, or remove the file."
)

_LOGIN, _DATABASE, _TLS, _PG_HBA = "login", "database", "tls", "pg_hba"
_HOST, _UNREACHABLE = "host", "unreachable"
_MYSQL_CODES = {1045: _LOGIN, 1698: _LOGIN, 1049: _DATABASE, 3159: _TLS}
_PG_SQLSTATES = {"28P01": _LOGIN, "3D000": _DATABASE}
# PyMySQL's code for no connection and PostgreSQL's 28000 each cover several causes, which only
# the text tells apart.
_MYSQL_NO_CONNECTION = 2003
_SEVERAL_CAUSES = frozenset({_MYSQL_NO_CONNECTION, "28000"})
HOST_NOT_FOUND = re.compile(
    r"failed to resolve host|could not translate host name|nodename nor servname|"
    r"name or service not known|name resolution|no address associated with"
)
# How psycopg words a failed connect. A query on an open connection can time out too, and then
# neither the security group nor the route is at fault.
UNREACHABLE = re.compile(
    r"connection timeout expired|connection (?:failed|is bad|to server at)\b.*(?:timeout expired|"
    r"timed out|connection refused|no route to host|is unreachable|host is down)"
)
# In this order. Unless TLS is required, libpq tries with TLS first and, when the server refuses
# that, once more without it. The server can refuse the second attempt only because it has no
# TLS, so a pg_hba.conf line is the cause only when it is the first line.
_TEXTS = (
    (_LOGIN, re.compile(
        r"authentication failed for user|access denied for user|no password supplied|"
        r'role ".*" does not exist'
    )),
    (_DATABASE, re.compile(r'unknown database|database ".*" does not exist')),
    (_PG_HBA, re.compile(r"\A.*(?:no pg_hba\.conf entry for|pg_hba\.conf rejects)")),
    (_HOST, HOST_NOT_FOUND),
    (_UNREACHABLE, UNREACHABLE),
)
# Limits below max_connections, by what the server calls them.
_OWN_LIMITS = (
    ("max_user_connections", "max_user_connections"),
    ("too many connections for role", "the CONNECTION LIMIT of the role"),
    ("too many connections for database", "the CONNECTION LIMIT of the database"),
)


def _source_cause(exc: BaseException, text: str) -> Optional[str]:
    """Which of the known causes ``exc`` is: by the code of the server or the driver, by
    ``text`` (lower case) only without one. psycopg gives a refused connection none."""
    driver = getattr(exc, "orig", None) or exc
    args = getattr(driver, "args", ())
    code: object = getattr(driver, "sqlstate", None)
    # A socket error's first argument is an errno, not MySQL's code.
    if args and isinstance(args[0], int) and not isinstance(driver, OSError):
        code = args[0]
    if code is not None and code not in _SEVERAL_CAUSES:
        return _MYSQL_CODES.get(code) or _PG_SQLSTATES.get(code)  # type: ignore[arg-type,call-overload]
    for cause, pattern in _TEXTS:
        if pattern.search(text):
            return cause
    # Every socket error is a 2003, a failed TLS handshake too.
    if code == _MYSQL_NO_CONNECTION and "[ssl" not in text:
        return _UNREACHABLE
    return None


def explain_source_error(
    exc: BaseException, conn: SourceConnectionConfig, password: Optional[SecretValue] = None
) -> "Optional[tuple[str, str]]":
    """What happened (a header) and what to do (a body) for a source connection that failed,
    or ``None`` when the cause is none of the known ones: the driver's text is all there is.
    """
    from dsql_migrator.core.rds_metadata import parse_rds_region
    from dsql_migrator.core.secrets import _is_loopback
    from dsql_migrator.core.source_dialect import dialect_for

    text = driver_message(exc).lower()
    postgres = conn.source_type is SourceType.POSTGRES
    if conn.require_tls and any(needle in text for needle in _TLS_NOT_OFFERED):
        return "The source does not offer TLS", SOURCE_TLS_NOT_OFFERED
    if conn.require_tls and postgres and "certificate verify failed" in text:
        return "The source's TLS certificate was refused", PG_ROOT_CERT_REFUSED
    if dialect_for(conn.source_type).is_too_many_connections(exc):
        limit = next((name for words, name in _OWN_LIMITS if words in text), "max_connections")
        return (
            "The source has no free connection",
            f"The source is at a connection limit ({limit}). Close connections that are not "
            "needed, or raise the limit, then try again.",
        )
    cause = _source_cause(exc, text)

    def shown(name: str) -> str:
        # A connection URL can be entered as the host, and a password can equal a name.
        return redact_credentials(name, password)

    if cause == _LOGIN:
        user = f' of the user "{shown(conn.username)}"' if conn.username else ""
        from_here = (
            "" if postgres
            else " A MySQL user must also be allowed to log in from this app's address."
        )
        return (
            "Wrong user name or password",
            f"The source refused the login{user}. Check the user name and the password, or "
            f"the secret that holds them.{from_here}",
        )
    if cause == _DATABASE:
        if conn.database:
            missing = f'The source has no database named "{shown(conn.database)}". Check the name.'
        else:
            missing = (
                "No database name was entered, so PostgreSQL looked for a database with the "
                "user's name. Enter the database name."
            )
        schema = " PostgreSQL needs the name of a database, not of a schema." if postgres else ""
        return "Database not found", missing + schema
    if cause == _TLS:
        # Not "turn on Require TLS": PyMySQL uses TLS without it whenever the server offers TLS.
        return (
            "The source requires TLS but does not offer it",
            "The source refuses connections without TLS (require_secure_transport), but TLS is "
            "not enabled on it. Enable TLS on the source, then try again.",
        )
    if cause == _PG_HBA:
        return (
            "The source does not allow this connection",
            "pg_hba.conf on the source has no entry that allows this user, this database and the "
            "address of this app. Add one, reload the PostgreSQL configuration, then try again.",
        )
    if cause == _HOST:
        return (
            "Host name not found",
            f'No address was found for "{shown(conn.host)}". Check the host name. If it is right, '
            "the network this app runs in cannot resolve it: check the DNS settings of its VPC.",
        )
    if cause == _UNREACHABLE:
        where = f"No connection to {shown(conn.host)} on port {conn.port} could be opened. "
        if _is_loopback(conn.host.strip().lower()):
            return (
                "The source cannot be reached",
                f"{where}Check that the database, or the tunnel to it, runs on this machine "
                "and uses that port.",
            )
        running = (
            " Also check that the database is running (status Available)."
            if parse_rds_region(conn.host)
            else ""
        )
        return (
            "The source cannot be reached",
            f"{where}The source's security group must accept this app on that port, and this "
            f"app's VPC needs a route to the source. Check the host and the port too.{running}",
        )
    return None


def source_connection_failure(
    exc: BaseException, conn: SourceConnectionConfig, password: Optional[SecretValue] = None
) -> ConnectionResult:
    """The result of a source connection test that ended with ``exc``."""
    return failed_connection(
        explain_source_error(exc, conn, password),
        driver_message(exc, password),
        otherwise="The source connection failed",
    )


def source_error_text(
    exc: BaseException,
    conn: Optional[SourceConnectionConfig],
    password: Optional[SecretValue] = None,
) -> str:
    """One line about ``exc`` for a screen that says itself what failed: the explanation when
    the source connection did, else the first line of the error.

    Only the source is read through SQLAlchemy, which wraps the driver's error, so an Aurora
    DSQL error of the same run is never explained as the source's."""
    if conn is not None and getattr(exc, "orig", None) is not None:
        explained = explain_source_error(exc, conn, password)
        if explained is not None:
            return ". ".join(explained)
    return driver_message(exc, password).splitlines()[0].strip()[:300]
