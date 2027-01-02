# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Target Aurora DSQL connection layer (psycopg v3 + IAM token auth).

The :class:`DsqlConnector` opens ``psycopg`` (v3) connections to an Amazon
Aurora DSQL cluster. DSQL speaks the PostgreSQL wire protocol but authenticates
with a short-lived IAM auth token used in place of a password, and it requires
optimistic-concurrency (OCC) semantics, so connections are opened in
``AUTOCOMMIT`` mode over TLS.

Dependency choice: the IAM auth token is generated directly via ``boto3``'s
``dsql`` client (``generate_db_connect_admin_auth_token`` /
``generate_db_connect_auth_token``). This is the documented, dependency-light
path and avoids adding the separate "Aurora DSQL Connector for Python" package,
in line with the project's minimal-dependency principle. The token generator is
injectable so unit tests can supply a fake and never call real AWS.

Guarantees implemented here:

- IAM token auto-refresh (Requirement 5.4): the token is short-lived, so it is
  cached with its expiry and regenerated automatically when expired or within a
  small safety margin before expiry. The cache is per process and single flight
  (:class:`_TokenSlot`): concurrent connects of one identity and cluster mint one
  token between them.
- AUTOCOMMIT + TLS (Requirement 5.4 / DSQL specifics): every connection is set
  to autocommit and connects with ``sslmode=verify-full`` as the configured
  ``username``/``database``: the cluster's certificate and host name are verified
  before the token is sent.
- Credential confidentiality (Property 7 / Requirement 9.2): the IAM token is a
  short-lived credential. It is wrapped in :class:`~dsql_migrator.config.SecretValue`
  so it is masked in reprs/logs, is never persisted in serialized config, and is
  redacted from any failure message.

OCC retry on ``SQLSTATE 40001`` is intentionally out of scope here; it is added
as a separate utility in a later subtask.
"""

from __future__ import annotations

import os
import re
import socket
import threading
import time
from concurrent.futures import Future
from typing import Any, Callable, Optional

import certifi

from dsql_migrator.config import SecretValue
from dsql_migrator.core.aws_session import build_session
from dsql_migrator.core.connection_errors import (
    HOST_NOT_FOUND,
    UNREACHABLE,
    driver_message,
    failed_connection,
    redact_credentials,
)
from dsql_migrator.core.models import ConnectionResult, TargetConnectionConfig

# DSQL admin database role; selects the admin token-generation API.
# TCP keepalive / dead-peer detection for the DSQL connection. A blackholed socket is
# otherwise indistinguishable from a slow query, and the load path has no other bound on
# it. Detection lands at roughly idle + interval x count.
_KEEPALIVE_IDLE_SECONDS = 60
_KEEPALIVE_INTERVAL_SECONDS = 20
_KEEPALIVE_COUNT = 3
_DEAD_PEER_TIMEOUT_SECONDS = 120

ADMIN_USERNAME = "admin"

# DSQL IAM auth tokens are short-lived. 900s (15 min) is the DSQL default.
DEFAULT_TOKEN_EXPIRY_SECONDS = 900

# Regenerate the token this many seconds before its nominal expiry so an
# in-flight connect never races a just-expired token.
DEFAULT_REFRESH_MARGIN_SECONDS = 60

# Bound the TCP connect so an unreachable DSQL endpoint fails fast rather than
# blocking the UI "Test connection" / prerequisite probe on the OS default.
# Mirrors the source introspector's 10s connect_timeout.
DEFAULT_CONNECT_TIMEOUT_SECONDS = 10

# Lowercase substrings of libpq/OpenSSL messages for a transient connection
# failure that carries NO SQLSTATE (the server never answered): a dropped socket,
# TLS teardown, or a connect that timed out / was rate-limited. Used only as a
# fallback when the exception TYPE was lost (a wrapped/re-raised error); a live
# psycopg OperationalError/InterfaceError is classified by type below.
TRANSIENT_CONN_SIGNATURES = (
    "ssl error",
    "unexpected eof",
    "eof detected",
    "server closed the connection",
    "connection already closed",
    "connection is closed",
    "connection is lost",
    "connection reset",
    "consuming input failed",
    "could not receive data",
    "could not send data",
    "terminating connection",
    "broken pipe",
    "no connection to the server",
    "connection not open",
    "connection timeout expired",
    "timeout expired",
    "timed out",
)


def is_transient_connection_error(exc: BaseException) -> bool:
    """True for a transient DSQL connection-level error worth retrying.

    Two recoverable shapes, both fixed by opening a FRESH connection (which
    re-mints a short-lived IAM token) and replaying the idempotent work:

    1. **SQLSTATE class ``08``** -- a connection exception the server reported
       (e.g. an expired token, admin-closed connection).
    2. **No SQLSTATE** -- the server never answered, so this is a
       connection/network failure (dropped socket, TLS teardown, connect timeout,
       unreachable address, or DSQL's new-connection rate limit rejecting the
       connect under a burst). A genuine row/constraint error ALWAYS carries a
       SQLSTATE, so a psycopg error with ``sqlstate=None`` is a connection failure.
       The exception TYPE gates this so a caller's own no-SQLSTATE structural
       error (a ``ValueError`` etc.) is NOT misclassified as retryable.

    Shared by every DSQL connect/execute path (the batched loader's pool leases
    AND the per-table DROP+recreate connect) so a connection storm -- e.g. many
    table workers opening fresh connections at once when a wave of tables finishes
    together -- is absorbed by reconnecting instead of failing the table.
    """
    state = getattr(exc, "sqlstate", None)
    if isinstance(state, str) and state.startswith("08"):
        return True
    if state is None:
        # A no-SQLSTATE error is transient only when it is CONNECTION-level. Treating
        # "anything raised from the psycopg module" as transient caught psycopg's
        # CLIENT-side errors too -- a value it cannot adapt, or a statement it cannot
        # render -- and those never succeed on retry. Reachable from real SOURCE DATA, not
        # just a tool bug: a MySQL TEXT column holding a 0x00 byte raises
        # ``DataError("PostgreSQL text fields cannot contain NUL (0x00) bytes")`` with no
        # sqlstate, so the batch retried its full budget with backoff and then failed with
        # an opaque message, instead of failing at once and naming the row. Matched on the
        # MRO NAMES so real psycopg subclasses (ConnectionTimeout, ...) still qualify while
        # ProgrammingError / DataError do not. ``DatabaseError`` is deliberately NOT in the
        # set: it is the shared base of ProgrammingError and DataError too, so including it
        # would re-admit exactly the client-side errors this narrowing excludes.
        connection_level = {"OperationalError", "InterfaceError"}
        if any(cls.__name__ in connection_level for cls in type(exc).__mro__):
            return True
        message = str(exc).lower()
        return any(sig in message for sig in TRANSIENT_CONN_SIGNATURES)
    return False


# A session the server ended (G141): 57P01 admin_shutdown (``pg_terminate_backend``, a
# shutdown), 57P02 crash_shutdown and 57P03 cannot_connect_now (a server not accepting
# connections yet). The connection is gone, as after a class-08 / no-SQLSTATE drop, so a
# caller replaces it and replays its idempotent work -- as the CDC sink already treats class
# 57 (DsqlSinkTask.isTransient, which names Aurora DSQL's idle close among closes that can
# surface that way). Not 57014 (a cancelled statement): the session survives it.
_SERVER_ENDED_SESSION_SQLSTATES = frozenset({"57P01", "57P02", "57P03"})


def is_dropped_connection(exc: BaseException) -> bool:
    """Is ``exc`` a lost target connection -- :func:`is_transient_connection_error` (class
    ``08`` or no SQLSTATE), or a session the server ended (57P01 / 57P02 / 57P03)?

    The one definition of "the target connection is gone" for every path that replaces the
    connection and replays idempotent work on a fresh one: Validation's target reads (its
    reconnecting proxy) and Full Load's target catalog read before a recreate.
    :func:`is_transient_connection_error` stays the narrower connect-level check.
    """
    return (
        is_transient_connection_error(exc)
        or getattr(exc, "sqlstate", None) in _SERVER_ENDED_SESSION_SQLSTATES
    )


# Aurora DSQL's "server unavailable" (troubleshooting guide): a temporary service condition
# after which the connection stays open. Exactly XX000: XX001 (data corrupted) and XX002
# (index corrupted) share its class but are not transient.
SERVER_UNAVAILABLE_SQLSTATE = "XX000"


def is_server_unavailable(exc: BaseException) -> bool:
    """True for Aurora DSQL's temporary "server unavailable" (``SQLSTATE XX000``) on a TARGET call.

    Aurora DSQL documents it as a temporary service condition: the connection stays usable,
    and the whole transaction -- COMMIT included -- is retried with exponential backoff and
    jitter. If it came while committing, the transaction MAY have committed, so compose this
    predicate only into retries whose re-run is exact even then -- never into
    :func:`~dsql_migrator.core.occ.with_occ_retry`'s default. A non-idempotent DDL handles the
    uncertain outcome itself.

    Keyed on the exception's own ``sqlstate`` (psycopg raises ``InternalError_``), like
    :func:`~dsql_migrator.core.occ.is_occ_conflict`, so a deliberately terminal wrapper is
    never retried. Target only: a PostgreSQL SOURCE raising ``XX000`` is a genuine internal
    error.
    """
    return getattr(exc, "sqlstate", None) == SERVER_UNAVAILABLE_SQLSTATE


# Aurora DSQL's per-transaction limits on a READ (quotas page): ``54000`` "transaction age
# limit of 300s exceeded" and ``53200`` past the 128 MiB of query memory per transaction.
TRANSACTION_AGE_LIMIT_SQLSTATE = "54000"
_STATEMENT_LIMIT_SQLSTATES = frozenset({TRANSACTION_AGE_LIMIT_SQLSTATE, "53200"})


def is_dsql_statement_limit(exc: BaseException) -> bool:
    """True when Aurora DSQL stopped a statement at one of its per-transaction limits.

    ``SQLSTATE 54000`` (300 s) or ``53200`` (query memory). Neither is transient: the same
    statement fails the same way again, so a retry, or a second run of the same scan without
    one of its columns, only repeats the wait (G138).
    """
    return getattr(exc, "sqlstate", None) in _STATEMENT_LIMIT_SQLSTATES


# A token generator takes (hostname, region, expires_in_seconds) and returns the
# token string. It is injectable so tests can supply a fake (no real AWS calls).
TokenGenerator = Callable[[str, str, int], str]

# A connect factory mirrors ``psycopg.connect`` and returns a connection object.
ConnectFactory = Callable[..., Any]

# An IPv4 resolver maps a hostname to one of its IPv4 (A-record) addresses, or
# None when it has no IPv4 / cannot be resolved. Injectable so unit tests never do
# real DNS.
Ipv4Resolver = Callable[[str], Optional[str]]


def _resolve_ipv4(host: str) -> Optional[str]:
    """Return an IPv4 (A-record) address for ``host``, or ``None``.

    Aurora DSQL endpoints are **dual-stack** (both A and AAAA records). In an
    IPv4-only VPC (e.g. an ECS task with no IPv6 egress), a reconnect that libpq
    routes to the AAAA (IPv6) address fails with ``Network is unreachable`` -- and
    when a transient DSQL event forces many reconnects at once, that can fail an
    in-flight Full Load even though IPv4 is perfectly reachable. Resolving the
    IPv4 here lets :meth:`DsqlConnector.connect` pin the TCP target to IPv4 via
    ``hostaddr`` (the DNS ``host`` is still passed for TLS SNI / cert verification),
    so every connect and reconnect stays on the reachable address family. Returns
    ``None`` (caller falls back to default host-based resolution) if there is no
    IPv4 or the lookup fails, so an IPv6-only environment is unaffected.
    """
    try:
        infos = socket.getaddrinfo(host, 5432, socket.AF_INET, socket.SOCK_STREAM)
    except OSError:
        return None
    for info in infos:
        sockaddr = info[4]
        if sockaddr and sockaddr[0]:
            return sockaddr[0]
    return None


def _ca_file() -> str:
    """The CA certificates a cluster's certificate is verified against: the file
    ``SSL_CERT_FILE`` names, else certifi's, which holds the Amazon roots.

    ``SSL_CERT_FILE`` is where a network that inspects TLS puts its own CA for OpenSSL and
    Python. As they do, a file that does not exist is ignored. Not ``sslrootcert=system``:
    the libpq in psycopg's binary wheel finds no system certificates.
    """
    named = os.environ.get("SSL_CERT_FILE", "").strip()
    return named if named and os.path.isfile(named) else certifi.where()


def _default_token_generator(
    username: str, aws_profile: Optional[str] = None
) -> TokenGenerator:
    """Build the default DSQL IAM token generator from the shared session.

    The ``dsql`` client is created from the single shared ``boto3.Session``
    (built via :func:`dsql_migrator.core.aws_session.build_session`, honoring the
    optional global ``aws_profile``), so DSQL token generation shares the same
    credential context as every other AWS client and there is no per-service
    credential context (Requirements 9.5, 9.7). The admin token API is used for
    the ``admin`` role and the standard db-connect token API otherwise. ``boto3``
    is imported lazily inside ``build_session``.

    Each mint builds its session and client, once per token: a process mints one token per
    identity and cluster at a time (:class:`_TokenSlot`), so that is one client at a time,
    not one per connect. A client kept for the life of the process would sign with the
    credentials it resolved first, and a profile whose keys are rewritten on disk (a
    credentials helper rotating them) would then fail every connect once the old keys
    expire; a new session per mint reads them as they are now.
    """

    use_admin = username == ADMIN_USERNAME

    def generate(hostname: str, region: str, expires_in: int) -> str:
        session = build_session(aws_profile)
        client = session.client("dsql", region_name=region)
        if use_admin:
            return client.generate_db_connect_admin_auth_token(
                hostname, region, expires_in
            )
        return client.generate_db_connect_auth_token(hostname, region, expires_in)

    return generate


# The wall clock a cached token is also checked against (a seam for tests). Aurora DSQL judges
# a token by the wall-clock time it was signed at, while the connector's monotonic clock stops
# while the host sleeps (macOS and Linux both): a token minted before a laptop suspend still
# looked fresh after it, and every connector in the process was handed it.
_wall_clock: Callable[[], float] = time.time


class _CachedToken:
    """A generated IAM token together with the clock values at which it is replaced: the
    connector's clock (``refresh_at``) and the wall clock (``wall_refresh_at``), whichever
    comes first."""

    __slots__ = ("secret", "refresh_at", "wall_refresh_at")

    def __init__(
        self, secret: SecretValue, refresh_at: float, wall_refresh_at: float
    ) -> None:
        self.secret = secret
        self.refresh_at = refresh_at
        self.wall_refresh_at = wall_refresh_at

    def fresh(self, now: float, wall_now: float) -> bool:
        return now < self.refresh_at and wall_now < self.wall_refresh_at


class _TokenSlot:
    """A cached IAM token and the mint of its successor in flight (single flight).

    Every connector of one identity and cluster in a process shares one slot
    (:func:`_shared_token_slot`): concurrent connects -- a loader's writer threads opening
    their connections together at a table's start, every short-lived connector a run builds
    -- mint ONE token between them. The first caller mints; the others wait for its token,
    or get its error, instead of minting their own. A connector with an injected token
    generator or clock (a test's) keeps a slot of its own.
    """

    __slots__ = ("lock", "cached", "minting")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.cached: Optional[_CachedToken] = None
        self.minting: Optional[Future] = None


# The process's shared slots, by (profile, username, endpoint, region, expiry, margin).
_SHARED_TOKEN_SLOTS: dict[tuple, _TokenSlot] = {}
_SHARED_TOKEN_SLOTS_LOCK = threading.Lock()


def _shared_token_slot(key: tuple) -> _TokenSlot:
    """The process's slot for ``key``, created on first use."""
    with _SHARED_TOKEN_SLOTS_LOCK:
        slot = _SHARED_TOKEN_SLOTS.get(key)
        if slot is None:
            slot = _SHARED_TOKEN_SLOTS[key] = _TokenSlot()
        return slot


# Lowercase substrings of a connect failure in which Aurora DSQL refused the IAM token itself
# (not the network or the cluster): that token is dropped from its slot, so the next connect
# mints one from the credentials as they are now -- a token minted before the operator fixed
# them is not handed out again for the rest of its life. A false match costs one mint.
_TOKEN_REFUSED_SIGNATURES = (
    "authentication failed",
    "access denied",
    "accessdenied",
    "not authorized",
    "token",
    "signature",
)


def _token_refused(exc: BaseException) -> bool:
    """Whether a failed connect says the token was refused (SQLSTATE class 28, or its text)."""
    state = getattr(exc, "sqlstate", None)
    if isinstance(state, str) and state.startswith("28"):
        return True
    message = str(exc).lower()
    return any(signature in message for signature in _TOKEN_REFUSED_SIGNATURES)


class DsqlConnector:
    """Opens autocommit, TLS psycopg connections to Aurora DSQL using IAM tokens.

    The connector caches the generated IAM token and regenerates it automatically
    when it is expired or within ``refresh_margin_seconds`` of expiry, so callers
    never have to manage token lifetime. The cache is shared by every connector of the
    same identity and cluster in the process, and one caller mints at a time
    (:class:`_TokenSlot`). The token value is wrapped in :class:`SecretValue` and is never
    logged or persisted in plaintext.
    """

    def __init__(
        self,
        config: TargetConnectionConfig,
        *,
        aws_profile: Optional[str] = None,
        token_generator: Optional[TokenGenerator] = None,
        connect_factory: Optional[ConnectFactory] = None,
        token_expiry_seconds: int = DEFAULT_TOKEN_EXPIRY_SECONDS,
        refresh_margin_seconds: int = DEFAULT_REFRESH_MARGIN_SECONDS,
        connect_timeout_seconds: int = DEFAULT_CONNECT_TIMEOUT_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        ipv4_resolver: Optional[Ipv4Resolver] = None,
    ) -> None:
        """Create a connector.

        ``aws_profile`` is the optional single global AWS named profile applied
        when building the default ``boto3``-backed token generator, so DSQL token
        generation uses the same shared credential context as all other AWS
        clients (Requirements 9.5, 9.7); when ``None`` the standard credential
        chain is used. It is ignored when ``token_generator`` is injected.
        ``token_generator`` produces an IAM auth token for
        ``(hostname, region, expires_in)``; the default builds its ``dsql``
        client from the shared :func:`build_session`. ``connect_factory`` opens a
        connection (default ``psycopg.connect``). Both are injectable so unit
        tests never reach real AWS or a real cluster. ``clock`` supplies a
        monotonic time source for the token cache and is injectable for
        deterministic tests.
        """
        if refresh_margin_seconds >= token_expiry_seconds:
            raise ValueError(
                "refresh_margin_seconds must be smaller than token_expiry_seconds"
            )

        self._config = config
        self._token_generator = token_generator or _default_token_generator(
            config.username, aws_profile
        )
        self._connect_factory = connect_factory or _default_connect_factory()
        self._token_expiry_seconds = token_expiry_seconds
        self._refresh_margin_seconds = refresh_margin_seconds
        self._connect_timeout = connect_timeout_seconds
        self._clock = clock
        # Pin DSQL connects to IPv4 (see _resolve_ipv4) so a reconnect in an
        # IPv4-only network never routes to an unreachable IPv6 address. Injectable
        # so unit tests do no real DNS.
        self._ipv4_resolver = ipv4_resolver or _resolve_ipv4
        # The token store this connector shares with the process's other connectors of the
        # same identity and cluster; an injected generator or clock keeps its own.
        self._token_slot = (
            _shared_token_slot((
                aws_profile or None, config.username, config.cluster_endpoint,
                config.region, token_expiry_seconds, refresh_margin_seconds,
            ))
            if token_generator is None and clock is time.monotonic
            else _TokenSlot()
        )
        # The token this connector used last (redacted from its failure messages).
        self._cached: Optional[_CachedToken] = None

    def _current_token(self) -> SecretValue:
        """Return a valid IAM token, regenerating it when expired/near expiry.

        The freshly generated token is cached with a refresh deadline of
        ``expiry - margin`` so it is replaced before it can actually expire
        (Requirement 5.4), by the connector's clock and by the wall clock, whichever comes
        first (see :data:`_wall_clock`). Single flight (:class:`_TokenSlot`): while one
        caller mints, every other caller waits for that token -- or that error -- instead
        of minting its own.
        """
        now, wall_now = self._clock(), _wall_clock()
        slot = self._token_slot
        with slot.lock:
            cached = slot.cached
            if cached is not None and cached.fresh(now, wall_now):
                self._cached = cached
                return cached.secret
            minting = slot.minting
            leader = minting is None
            if leader:
                minting = slot.minting = Future()
        if not leader:
            cached = minting.result()  # the leader's token, or the leader's error raised
            self._cached = cached
            return cached.secret
        try:
            raw_token = self._token_generator(
                self._config.cluster_endpoint,
                self._config.region,
                self._token_expiry_seconds,
            )
            lifetime = self._token_expiry_seconds - self._refresh_margin_seconds
            cached = _CachedToken(
                secret=SecretValue(raw_token),
                refresh_at=now + lifetime,
                wall_refresh_at=wall_now + lifetime,
            )
        except BaseException as exc:
            with slot.lock:
                slot.minting = None
            minting.set_exception(exc)
            raise
        with slot.lock:
            slot.cached, slot.minting = cached, None
        minting.set_result(cached)
        self._cached = cached
        return cached.secret

    def _forget_token(self, token: SecretValue) -> None:
        """Drop ``token`` from the slot unless a newer one has replaced it already."""
        slot = self._token_slot
        with slot.lock:
            if slot.cached is not None and slot.cached.secret is token:
                slot.cached = None

    def connect(self) -> Any:
        """Open an autocommit, TLS connection to DSQL using an IAM token.

        The token is supplied as the connection password. The connection is set
        to ``autocommit`` (DSQL's OCC model has no multi-statement transactions
        in the usual sense) and uses ``sslmode=verify-full``: DSQL mandates TLS, and the
        token must reach only the cluster it is for.
        """
        token = self._current_token()
        # Pin the TCP target to IPv4 when the endpoint resolves to one: DSQL is
        # dual-stack, and in an IPv4-only network libpq may otherwise (re)connect to
        # the unreachable IPv6 address ("Network is unreachable"). ``hostaddr`` sets
        # the connect IP while ``host`` stays the DNS name for TLS SNI / certificate
        # verification. Falls back to host-only resolution when there is no IPv4.
        try:
            ipv4 = self._ipv4_resolver(self._config.cluster_endpoint)
        except Exception:  # noqa: BLE001 - resolution is best-effort; fall back
            ipv4 = None
        connect_kwargs: dict[str, Any] = dict(
            host=self._config.cluster_endpoint,
            port=5432,
            dbname=self._config.database,
            user=self._config.username,
            password=token.reveal(),
            sslmode="verify-full",
            sslrootcert=_ca_file(),
            autocommit=True,
            # Pin the output-formatting GUCs that Validation's checksum render depends on,
            # so a byte-identical value renders identically regardless of any role/cluster
            # default: TimeZone (to_char(... AT TIME ZONE 'UTC') / to_char(...) for
            # DATETIME->timestamp), DateStyle + IntervalStyle (DATE / INTERVAL via col::text).
            # The PostgreSQL SOURCE pins exactly these (source_dialect/postgres.py), and the
            # DSQL target's documented defaults ARE these -- but relying on an unpinned default
            # is fragile, so pin them explicitly. These are the SINGLE shared DSQL connection
            # (loader + DDL apply + validator + query playground + prereq probe), and pinning is
            # zero-risk to the load/apply paths: INSERTs bind typed psycopg params (not
            # locale-formatted text) and DDL is not locale-sensitive -- these GUCs only affect
            # OUTPUT text formatting.
            #
            # extra_float_digits is the fourth pin, and unlike the other three it is NOT
            # merely belt-and-suspenders: Validation renders a PostgreSQL source's scalar
            # real/double precision on BOTH ends as ``to_jsonb(col)::text``, whose digit
            # count this GUC controls. Aurora DSQL's default is 1 and the source pins 3 --
            # equal output, because from PostgreSQL 12 on ANY value > 0 selects the same
            # shortest-round-tripping text -- but a value <= 0 truncates, and a role-level
            # ``ALTER ROLE ... SET extra_float_digits`` would then FALSE-MISMATCH every float
            # column of every table. Live-measured on the DSQL target over 2000 random float8
            # + 2000 random float4 values: the aggregate md5 is identical to the source at
            # DSQL's 1 and at 3, and DIFFERS at 0 and at -5. Aurora DSQL accepts it both as a
            # startup option and as a session SET (live-verified), so pinning is safe here.
            #
            # NOTE: we deliberately do NOT pin lc_numeric here. Aurora DSQL REJECTS it as a
            # startup/session GUC ("FATAL: setting configuration parameter \"lc_numeric\" not
            # supported"), so passing it makes EVERY DSQL connection fail (live-verified). It is
            # also unnecessary: the checksum renders a numeric as ``round(col, s)::text`` and
            # numeric_out consults no locale, so source and target agree on the decimal point
            # without it (the fixed-width ``to_char`` mask this replaced already hard-coded a
            # literal '.' rather than the locale-aware 'D' template, so lc_numeric never
            # reached the numeric checksum either).
            options=(
                "-c TimeZone=UTC -c DateStyle=ISO -c IntervalStyle=postgres"
                " -c extra_float_digits=3"
            ),
            # Bound the TCP connect so an unreachable endpoint (wrong host, VPC the
            # tool can't egress to, security-group filtered) fails fast instead of
            # blocking the UI "Test connection" / prerequisite probe indefinitely on
            # the OS default. Mirrors the source introspector's connect_timeout.
            connect_timeout=self._connect_timeout,
            # Bound a connection whose peer stops answering. connect_timeout covers only
            # the HANDSHAKE, so a socket blackholed mid-statement (NAT/ENI idle timeout,
            # a dropped ENI) left cursor.execute waiting on the OS default -- which is how
            # a single wedged write batch could block Stop indefinitely: the batch never
            # returns, so the drain never completes and the thread pool cannot be torn
            # down (threads, unlike the worker processes, cannot be terminated).
            #
            # Keepalives are the right mechanism here rather than statement_timeout: they
            # probe only when nothing is in flight, so a healthy-but-slow statement (a
            # large keyset checksum page) is never cut short, while a DEAD peer is
            # detected and the driver raises -- which the existing OCC/reconnect retry
            # already handles. Mirrors what the PostgreSQL SOURCE engine already sets
            # (source_dialect/postgres.py). tcp_user_timeout is milliseconds and is a
            # no-op on platforms without TCP_USER_TIMEOUT (macOS dev), effective on the
            # Linux deploy target.
            keepalives=1,
            keepalives_idle=_KEEPALIVE_IDLE_SECONDS,
            keepalives_interval=_KEEPALIVE_INTERVAL_SECONDS,
            keepalives_count=_KEEPALIVE_COUNT,
            tcp_user_timeout=_DEAD_PEER_TIMEOUT_SECONDS * 1000,
        )
        if ipv4:
            connect_kwargs["hostaddr"] = ipv4
        try:
            connection = self._connect_factory(**connect_kwargs)
        except Exception as exc:
            if _token_refused(exc):
                # Shared by the process's other connectors: never hand a refused token out
                # again (see _TOKEN_REFUSED_SIGNATURES).
                self._forget_token(token)
            raise
        # Defensively enforce autocommit even if the driver ignored the kwarg.
        try:
            if getattr(connection, "autocommit", True) is not True:
                connection.autocommit = True
        except Exception:  # noqa: BLE001 - best-effort; connect already succeeded
            pass
        return connection

    def test_connection(self) -> ConnectionResult:
        """Validate connectivity by executing ``SELECT 1`` (Requirement 5.4).

        Returns a success/failure :class:`ConnectionResult`. On failure the
        reason is returned with the IAM token redacted (Property 7 / 9.2).
        """
        connection: Optional[Any] = None
        try:
            connection = self.connect()
            cursor = connection.cursor()
            try:
                cursor.execute("SELECT 1")
                cursor.fetchone()
            finally:
                _safe_close(cursor)
            return ConnectionResult(success=True, detail="Connection successful.")
        except Exception as exc:  # noqa: BLE001 - surfaced as a failure reason
            token = self._cached.secret if self._cached is not None else None
            reason = driver_message(exc, token)
            return failed_connection(
                explain_target_error(reason, self._config),
                reason,
                otherwise="Could not connect to Aurora DSQL",
            )
        finally:
            if connection is not None:
                _safe_close(connection)


def _default_connect_factory() -> ConnectFactory:
    """Build the default psycopg (v3) connect factory.

    ``psycopg`` is imported lazily so importing this module does not require the
    binary driver to be importable in environments that only need the class.
    """

    def connect(**kwargs: Any) -> Any:
        import psycopg  # local import: keep module import light

        return psycopg.connect(**kwargs)

    return connect


# PostgreSQL's time and time with time zone, date, timestamp and timestamp with time zone
# (pg_type OIDs, the same on Aurora DSQL).
TIME_OID = 1083
TIMETZ_OID = 1266
DATE_OID = 1082
TIMESTAMP_OID = 1114
TIMESTAMPTZ_OID = 1184


def load_times_as_text(context: Any, *, dates: bool = False) -> None:
    """Have ``context`` -- a psycopg connection or cursor -- hand ``time`` / ``timetz`` values
    over as the server's own text instead of a Python ``datetime.time``.

    Both types hold ``24:00:00``, the end of a day, which ``datetime.time`` cannot: psycopg's
    loader raises ``DataError`` ("can't parse time '24:00:00': hour must be in 0..23") on
    the client when such a value is fetched, from PostgreSQL and Aurora DSQL alike. For a
    read whose values are compared, not computed with. Anything without psycopg's
    ``adapters`` (a test double) is left as it is.

    ``dates``: ``date`` / ``timestamp`` / ``timestamptz`` too, which hold ``infinity``, a BC
    date and a year past 9999 that ``datetime`` cannot either ("date too large (after year
    10K)"), and which Full Load reads from a PostgreSQL source as text.
    """
    adapters = getattr(context, "adapters", None)
    if adapters is None:
        return
    from psycopg.types.string import TextLoader  # local import: keep module import light

    oids = (TIME_OID, TIMETZ_OID) + ((DATE_OID, TIMESTAMP_OID, TIMESTAMPTZ_OID) if dates else ())
    for oid in oids:
        adapters.register_loader(oid, TextLoader)


def _safe_close(closeable: Any) -> None:
    """Close a cursor/connection, swallowing any error during cleanup."""
    try:
        closeable.close()
    except Exception:  # noqa: BLE001 - cleanup must not raise
        pass


# Set by the deploy templates to the app stack's ``DsqlClusterArn`` parameter -- the ONE
# cluster whose dsql:DbConnect / dsql:DbConnectAdmin grant was generated for this
# deployment. Absent entirely = not a managed deployment (laptop / hand-rolled host),
# where the ambient credentials really are what decides.
GRANTED_CLUSTER_ENV = "DSQL_MIGRATOR_DSQL_CLUSTER_ARN"
# The ``DsqlEndpoint`` parameter: that cluster's host name when this deployment reaches it
# through a VPC endpoint, where its public name has no answer.
GRANTED_ENDPOINT_ENV = "DSQL_MIGRATOR_DSQL_ENDPOINT"


def granted_dsql_cluster_arn() -> Optional[str]:
    """The DSQL cluster ARN this deployment can connect to, or ``None`` if unknown.

    The app cannot read its own task role (no ``iam:Simulate*``), so the grant is
    *attested* by the template through an env var -- the same pattern as
    ``DSQL_MIGRATOR_SOURCE_SECRET_ARN``.
    """
    raw = os.environ.get(GRANTED_CLUSTER_ENV)
    return None if raw is None else raw.strip()


def granted_dsql_cluster_endpoint() -> Optional[str]:
    """The host name of the granted cluster, or ``None``.

    ``arn:aws:dsql:<region>:<acct>:cluster/<id>`` -> ``<id>.dsql.<region>.on.aws``, or the
    host name the deployment was given for that same cluster (``GRANTED_ENDPOINT_ENV``).
    Returns ``None`` for an unset/blank marker or a wildcard grant (``cluster/*``),
    where there is no single endpoint to name.
    """
    arn = granted_dsql_cluster_arn()
    if not arn:
        return None
    parts = arn.split(":")
    if len(parts) < 6 or not parts[5].startswith("cluster/"):
        return None
    region, identifier = parts[3].strip(), parts[5].split("/", 1)[1].strip()
    if not region or not identifier or "*" in identifier:
        return None
    given = os.environ.get(GRANTED_ENDPOINT_ENV, "").strip().lower()
    if given.split(".")[0] == identifier:
        return given
    return f"{identifier}.dsql.{region}.on.aws"


# The public name only: a private endpoint's second label is ``dsql-<suffix>``.
_PUBLIC_ENDPOINT = re.compile(r"([a-z0-9]+)\.dsql\.([a-z0-9-]+)\.on\.aws")


def _private_name_hint(endpoint: str) -> str:
    """Where to find the cluster's other host name, when its public one was entered."""
    public = _PUBLIC_ENDPOINT.fullmatch(endpoint.strip().rstrip(".").lower())
    if public is None:
        return ""
    return (
        " If the network has a VPC endpoint for Aurora DSQL, the cluster has another host name "
        f"there, {public[1]}.dsql-<suffix>.{public[2]}.on.aws: aws dsql "
        f"get-vpc-endpoint-service-name --identifier {public[1]} returns it as "
        "clusterVpcEndpoint."
    )


def _access_denied(config: TargetConnectionConfig) -> str:
    """What to do when Aurora DSQL refused the identity, by what THIS deployment was
    actually granted.

    "The identity needs dsql:DbConnectAdmin on this cluster" is true and useless on a
    managed deployment: the operator cannot edit the task role, because its
    ``dsql:DbConnect``/``DbConnectAdmin`` Resource is GENERATED from the app stack's
    ``DsqlClusterArn`` parameter -- ONE cluster ARN fixed at deploy time -- while the
    Connect screen accepts any endpoint they type. Typing a second cluster's endpoint
    (a perfectly reasonable thing to do when testing two sources) therefore fails with an
    IAM error whose only actionable fix is a stack parameter, and the app could not say so
    because it cannot observe its own role.
    """
    granted = granted_dsql_cluster_arn()
    if granted == "":
        return (
            "This deployment was not granted access to ANY Aurora DSQL cluster: its app "
            "stack's DsqlClusterArn parameter is empty, so no dsql:DbConnect permission was "
            "created. Update the stack with DsqlClusterArn set to this cluster."
        )
    endpoint = granted_dsql_cluster_endpoint()
    # The id only: a private endpoint of the same cluster has another name behind it.
    if endpoint and endpoint.split(".")[0] != config.cluster_endpoint.lower().split(".")[0]:
        return (
            f"This deployment is granted exactly ONE Aurora DSQL cluster, {endpoint}, and the "
            "endpoint entered is a different one. Connect to that cluster, or update the app "
            "stack's DsqlClusterArn parameter to this one (the task role's permission is "
            "generated from it, so it cannot be widened by hand)."
        )
    if config.username == "admin":
        needs = "It needs the IAM permission dsql:DbConnectAdmin on this cluster."
    else:
        needs = (
            "It needs the IAM permission dsql:DbConnect on this cluster, and the database role "
            f'"{redact_credentials(config.username)}" must be linked to it with AWS IAM GRANT.'
        )
    return (
        f"The cluster refused the AWS identity of this app. {needs} Check that the AWS profile "
        "or role in use is the one you expect."
    )


def _certificate_hint(reason: str) -> str:
    """The next step when the cluster's certificate was refused, or ``""``.

    libpq verifies it before it sends anything, so no token has left the tool.
    """
    low = reason.lower()
    if "does not match host name" in low:
        return (
            "the server that answered has a certificate for another name, so nothing was "
            "sent to it. Check the cluster endpoint, and that DNS or a proxy on your "
            "network does not send it to another server"
        )
    if "certificate verify failed" in low:
        return (
            "the server's certificate could not be verified, so nothing was sent to it. If "
            "a proxy on your network inspects TLS traffic, set the SSL_CERT_FILE environment "
            "variable to a PEM file that holds the public CA certificates and the proxy's, "
            f"then restart the tool. The CA certificates used were those in {_ca_file()}"
        )
    if "root certificate file" in low:
        return (
            f"the CA certificates in {_ca_file()} could not be read. Point the SSL_CERT_FILE "
            "environment variable to a PEM file, or unset it, then restart the tool"
        )
    return ""


_EXPIRED = re.compile(
    r"(?:token|credentials?|signature|session)\b.*\bexpired|expiredtoken"
)
_NO_CREDENTIALS = re.compile(
    r"unable to locate credentials|partial credentials found|"
    r"error when retrieving credentials|error loading sso token"
)


def explain_target_error(
    reason: str, config: TargetConnectionConfig
) -> "Optional[tuple[str, str]]":
    """What happened (a header) and what to do (a body) for a refused or failed connection
    to Aurora DSQL, from the driver's text; ``None`` when the cause is unclear.

    A raw psycopg or AWS error tells a non-expert little about whether the fix is IAM, the
    network or the endpoint. psycopg gives a failed connect no SQLSTATE, so only the text
    can tell."""
    if certificate := _certificate_hint(reason):
        return (
            "The cluster's TLS certificate was refused",
            f"{certificate[0].upper()}{certificate[1:]}.",
        )
    low = reason.lower()
    # Before the denial: Aurora DSQL reports a token of another Region as an access denial.
    if "valid region" in low or "provided region_name" in low:
        return (
            "The AWS region is wrong",
            f'"{redact_credentials(config.region)}" is not the region of this cluster. Enter the '
            "region that is part of the cluster endpoint: <cluster id>.dsql.<region>.on.aws.",
        )
    if _EXPIRED.search(low):
        return (
            "The AWS credentials have expired",
            "Sign in to AWS again (for example with aws sso login), then test again. If the "
            "credentials come from environment variables, set new ones and restart the tool.",
        )
    if _NO_CREDENTIALS.search(low):
        return (
            "No AWS credentials found",
            "Aurora DSQL needs a token made with AWS credentials, and this app has none. On "
            "ECS, give the task a task role; on EC2, give the instance an instance profile. "
            "On your own computer, sign in with aws sso login or aws configure, and choose "
            "that AWS profile on this step.",
        )
    if HOST_NOT_FOUND.search(low):
        return (
            "Cluster endpoint not found",
            f'No address was found for "{redact_credentials(config.cluster_endpoint)}". Copy '
            "the endpoint again from the Aurora DSQL console. If it is right, check the DNS "
            "settings of the network this app runs in.",
        )
    # A profile's role that cannot be assumed was refused by AWS, not by the cluster.
    if "assumerole" not in low and re.search(
        r"access ?denied|not authorized|authentication failed", low
    ):
        return "Access denied by Aurora DSQL", _access_denied(config)
    if UNREACHABLE.search(low):
        return (
            "The cluster cannot be reached",
            f"No connection to {redact_credentials(config.cluster_endpoint)} on port 5432 could "
            "be opened. Check the endpoint, and that the network this app runs in has a route "
            "to it (in a VPC: a NAT gateway or PrivateLink) and allows outbound traffic to port "
            f"5432.{_private_name_hint(config.cluster_endpoint)}",
        )
    if "does not support ssl" in low:
        return (
            "The server does not offer TLS",
            "Aurora DSQL always does, so another server answered. Check the cluster endpoint, "
            "and that DNS or a proxy on your network does not send it to another server.",
        )
    return None


def target_error_hint(exc: BaseException) -> Optional[str]:
    """Return an actionable hint for a DSQL-side LOAD/DDL failure, or ``None``.

    The Full Load per-table failure path already appends ``source_error_hint`` (which
    only recognizes MySQL source conditions), so a DSQL TARGET error -- an OCC-budget
    exhaustion, a per-table limit, or a constraint/type rejection -- reached the error
    log and UI as a bare driver message with no "what to do next". This is the target
    counterpart: it keys off the SQLSTATE when present, else recognizable text in the
    (already value-free) message, so every surface explains a target failure the same
    way. Returns ``None`` when the cause is unclear (the message already shows).

    ``exc`` may be the driver exception (``sqlstate`` set) OR a ``RuntimeError`` whose
    text embeds the sanitized ``first_error`` (and whose ``target_code``, when set, is that
    error's SQLSTATE), so both the code and the text are checked.
    """
    if certificate := _certificate_hint(str(exc)):
        return certificate
    code = str(getattr(exc, "sqlstate", "") or getattr(exc, "target_code", "") or "")
    low = str(exc).lower()
    # A NUL character in a string: psycopg refuses it before it reaches the target.
    if "cannot contain nul" in low:
        return (
            "a text value holds a NUL character (0x00), which PostgreSQL text cannot store. "
            "Remove the character at the source, or exclude the column, then load the table "
            "again"
        )
    # The quarantine cap: the message gives the first row's reason, which can be of any kind
    # (a value, a type, a permission), so no branch below may explain it.
    if "quarantine cap" in low:
        return (
            "Aurora DSQL refused too many rows of this table, so its load stopped. Fix the "
            "reason above (the column's type in Schema Conversion, or the values at the "
            "source) or exclude the column, then use Retry unfinished tables"
        )
    # Two source rows with one key on Aurora DSQL (batched_import.same_key_error).
    keep_apart = (
        "In Schema Conversion, give the key column a type that keeps the source's keys apart (the "
        "source column's type does), or correct the rows at the source. Apply the table again "
        "with Replace, then use Retry unfinished tables"
    )
    if "source repeats the values of key column" in low:
        return (
            "In Schema Conversion, choose a primary key that is unique at the source. Apply the "
            "table again with Replace, then use Retry unfinished tables"
        )
    if "have the same primary key in the aurora dsql type of" in low:
        return f"two different source values are one value in that type. {keep_apart}"
    if "although the table was empty when the load began" in low:
        return (
            "another source row has that key on Aurora DSQL, or another program wrote the row. Stop "
            "other writes to the table, then use Retry unfinished tables. If the table fails "
            "again, two source rows have one key: the key repeats at the source, or two different "
            f"values are one value in the key column's type. {keep_apart}"
        )
    if "already has the primary key of a source row" in low:
        return (
            "the row can be from an earlier load. If the table fails again after Drop & reload, "
            f"two different source values are one value in the key column's type. {keep_apart}"
        )
    # 40001 -- optimistic-concurrency conflict the retry budget could not clear.
    if code == "40001" or "40001" in low or "oc001" in low or "concurrency" in low:
        return (
            "Aurora DSQL optimistic-concurrency retries were exhausted for this table. "
            "Lower Tables in parallel or Batches per table and re-run — the load is "
            "idempotent (INSERT ... ON CONFLICT), so a re-run is safe"
        )
    # XX000 -- Aurora DSQL's temporary "server unavailable" outlasted the retries.
    if code == SERVER_UNAVAILABLE_SQLSTATE or "server unavailable" in low:
        return (
            "Aurora DSQL reported a temporary service condition (server unavailable, "
            "SQLSTATE XX000) that lasted longer than the automatic retries. Use Retry "
            "unfinished tables: the load is idempotent, so a re-run is safe. If it keeps "
            "happening, contact AWS Support"
        )
    # 54000 -- a per-table structural limit (too many indexes/columns, or a batch that
    # exceeded the row/parameter/time cap).
    if code == "54000" or "54000" in low:
        return (
            "the table hit an Aurora DSQL per-table limit (e.g. >24 indexes, the column "
            "count, or a per-transaction cap). Review the Schema Conversion warnings and "
            "drop what the target does not need, then re-run"
        )
    # Constraint violations (unique/not-null/check) -- a source value the target rejects.
    if code.startswith("23") or "violates" in low or "constraint" in low:
        return (
            "a row violates a target constraint (unique / not-null / check). Fix the "
            "offending source value, or adjust the target schema in Schema Conversion, "
            "then re-run — the reload is idempotent"
        )
    # Data errors (value too long, out of range, invalid text/type).
    if code.startswith("22") or "value too long" in low or "out of range" in low:
        return (
            "a value could not be stored on the target (too long, out of range, or a "
            "type mismatch). Check the column's Schema Conversion mapping (e.g. an "
            "oversized LOB, a TIME duration, or a narrowed numeric) and re-run"
        )
    return None


__all__ = [
    "DsqlConnector",
    "TokenGenerator",
    "ConnectFactory",
    "target_error_hint",
    "SERVER_UNAVAILABLE_SQLSTATE",
    "is_server_unavailable",
    "TRANSACTION_AGE_LIMIT_SQLSTATE",
    "is_dsql_statement_limit",
    "ADMIN_USERNAME",
    "DEFAULT_TOKEN_EXPIRY_SECONDS",
    "DEFAULT_REFRESH_MARGIN_SECONDS",
]
