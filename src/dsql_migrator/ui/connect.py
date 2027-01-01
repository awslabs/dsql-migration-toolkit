# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Connect screen: bring-your-own (BYO) source/target connection setup.

This is the preliminary step of the four-step migration workflow. The user
enters their own source (RDS / Aurora MySQL) and target (Aurora DSQL) connection
details, and can validate each connection before proceeding.

Credential handling (Property 7 / Requirement 9.2):

- The source password is held only in process memory for the current session
  (see :mod:`dsql_migrator.ui.session`) and is never persisted or logged.
- The source connection is exercised through a read-only-guarded engine, so a
  connection test can never write to the source (Property 1).
- The target (DSQL) authenticates with short-lived IAM tokens, so no password is
  collected or stored.

The pure helpers below (config building and connection testing) are independent
of NiceGUI so they can be unit tested directly; the page builder wires them to
NiceGUI widgets.
"""

from __future__ import annotations

import inspect
import re
from typing import Callable, Optional, Sequence

from sqlalchemy.engine import Engine

from dsql_migrator.config import ConnectDefaults, SecretValue, load_deployment_source
from dsql_migrator.core.connection_errors import redact_credentials
from dsql_migrator.core.introspector import SourceIntrospector, build_source_engine
from dsql_migrator.core.source_dialect import dialect_for
from dsql_migrator.core.activity_log import (
    ActivityCategory,
    ActivityStatus,
    log_activity,
)
from dsql_migrator.core.models import (
    AiAccessCheckResult,
    AiAssistConfig,
    ConnectionResult,
    SourceConnectionConfig,
    SourceType,
    TargetConnectionConfig,
)
from dsql_migrator.core.secrets import (
    SecretResolutionError,
    SourceSecretResolver,
    granted_source_secret_arn,
    resolve_source_secret,
    secret_host_refusal,
)
from dsql_migrator.core.target_connection import (
    DsqlConnector,
    granted_dsql_cluster_endpoint,
)
from dsql_migrator.ui.design import (
    EXPANSION_PANEL_CLASSES,
    INLINE_HINT_TEXT,
    inline_hint,
    radio_tiles,
    render_code,
    render_notice,
    section_header,
)
from dsql_migrator.ui.ai_assist import (
    AI_LATCHING_REASONS,
    AI_UNAVAILABLE,
    AI_UNVERIFIED,
    DEFAULT_BEDROCK_MODEL_ID,
    SUPPORTED_BEDROCK_MODELS,
    ai_availability,
    ai_is_usable,
    ai_settings_key,
    ai_unavailable_hint,
    build_ai_assist_config,
    map_access_check_display,
    run_verify_ai_access,
)
from dsql_migrator.ui.session import SessionConnectionState, SessionStore

# An AWS region token, e.g. "us-east-1", "ap-southeast-2", "eu-central-1".
_AWS_REGION_RE = re.compile(r"^[a-z]{2}-[a-z]+-\d+$")

# Label for the default profile option: the standard AWS credential chain
# (default chain + AWS_PROFILE), used when no named profile is selected.
ENV_CREDENTIAL_CHAIN_LABEL = "Environment credential chain (default)"

# Source authentication methods offered on the Connect screen. The default is a
# typed username/password; the alternative resolves both from an AWS Secrets
# Manager secret (e.g. an RDS/Aurora managed secret).
AUTH_METHOD_PASSWORD = "Username & password"
AUTH_METHOD_SECRET = "AWS Secrets Manager"

# Injection seams so the page can be unit tested with fakes (no real network).
SourceTester = Callable[[SourceConnectionConfig, Optional[SecretValue]], ConnectionResult]
TargetTester = Callable[[TargetConnectionConfig, Optional[str]], ConnectionResult]
# Lists the local named AWS profiles (botocore ``available_profiles``).
ProfileLister = Callable[[], Sequence[str]]
# Runs the "Verify AI access" preflight for a config + optional global profile.
VerifyAccessRunner = Callable[[AiAssistConfig, Optional[str]], AiAccessCheckResult]
# Best-effort fetch of the source RDS instance metadata for the overview
# diagram (injectable so the page is unit tested without AWS).
InstanceInfoFetcher = Callable[
    [SourceConnectionConfig, Optional[str]], Optional["SourceInstanceInfo"]
]


def _default_instance_info_fetcher(
    config: SourceConnectionConfig, aws_profile: Optional[str]
) -> "Optional[SourceInstanceInfo]":
    """Look up the source instance class via RDS (best effort; None on any miss).

    Only attempts the RDS API for an ``*.rds.amazonaws.com`` host; a non-RDS host
    or any error (e.g. missing ``rds:DescribeDBInstances``) yields ``None`` so the
    diagram simply omits the instance size.
    """
    from dsql_migrator.core.rds_metadata import (
        build_rds_client,
        describe_source_instance,
        parse_rds_region,
    )

    region = parse_rds_region(config.host)
    if region is None:
        return None
    try:
        client = build_rds_client(aws_profile, region)
        return describe_source_instance(client, config.host)
    except Exception:  # noqa: BLE001 - metadata is optional, never fatal
        return None


# Best-effort fetch of the target DSQL cluster "Name" tag for the overview
# diagram (injectable so the page is unit tested without AWS).
ClusterNameFetcher = Callable[
    [TargetConnectionConfig, Optional[str]], Optional[str]
]


def _default_cluster_name_fetcher(
    config: TargetConnectionConfig, aws_profile: Optional[str]
) -> Optional[str]:
    """Look up the target DSQL cluster's ``Name`` tag (best effort; None on miss).

    Uses the DSQL control plane (``GetCluster`` + ``ListTagsForResource``) with
    the shared session/global profile. Any error (missing permission, untagged,
    not found) yields ``None`` so the diagram falls back to the cluster id.
    """
    from dsql_migrator.core.dsql_metadata import (
        build_dsql_client,
        fetch_dsql_cluster_name,
    )

    try:
        client = build_dsql_client(aws_profile, config.region)
        return fetch_dsql_cluster_name(client, config.cluster_endpoint)
    except Exception:  # noqa: BLE001 - metadata is optional, never fatal
        return None



# A connection URL or a connection string, entered where a host name or a region belongs. It
# can hold a password, and those fields are shown, logged and saved with the session.
_NOT_A_HOST = re.compile(r"://|[@=\s]")


def build_source_config(
    *,
    host: str,
    port: int,
    database: Optional[str] = None,
    username: Optional[str] = None,
    source_type: SourceType = SourceType.MYSQL,
    require_tls: bool = False,
) -> SourceConnectionConfig:
    """Build and validate a :class:`SourceConnectionConfig` from form input.

    Validation (e.g. non-empty host, port range) is enforced by the Pydantic
    model and surfaces as a ``ValidationError`` for the caller to show. The
    database is optional: a connection test only needs to reach the server, so a
    blank database is normalized to ``None`` (a specific schema is selected later
    before introspection). The password is intentionally not part of this model.
    ``source_type`` (default MySQL) records the source engine and drives the
    source-reading dialect; the engine-type selector supplies it.
    """
    if _NOT_A_HOST.search(host) or "://" in f"{database} {username}":
        raise ValueError("a connection URL is not a host name")
    return SourceConnectionConfig(
        host=host,
        port=port,
        database=(database or "").strip() or None,
        username=username or None,
        source_type=source_type,
        require_tls=require_tls,
    )


def parse_region_from_endpoint(endpoint: str) -> Optional[str]:
    """Extract the AWS region from a DSQL cluster endpoint, or ``None``.

    Aurora DSQL endpoints have the form ``<cluster-id>.dsql.<region>.on.aws``
    (e.g. ``abc123.dsql.us-east-1.on.aws``), so the region is the DNS label
    immediately following the ``dsql`` segment. Returns ``None`` when the
    endpoint is blank or has no recognizable region, so the caller can leave the
    region field for manual entry instead of overwriting it with a guess.
    """
    host = (endpoint or "").strip().rstrip(".").lower()
    if not host:
        return None
    labels = host.split(".")
    for index, label in enumerate(labels[:-1]):
        if label == "dsql" or label.startswith("dsql-"):
            candidate = labels[index + 1]
            if _AWS_REGION_RE.match(candidate):
                return candidate
    return None


def build_target_config(
    *,
    cluster_endpoint: str,
    region: str,
    database: str = "postgres",
    username: str = "admin",
) -> TargetConnectionConfig:
    """Build and validate a :class:`TargetConnectionConfig` from form input."""
    if any(map(_NOT_A_HOST.search, (cluster_endpoint, region))) or "://" in username:
        raise ValueError("a connection URL is not a host name, a region or a user name")
    return TargetConnectionConfig(
        cluster_endpoint=cluster_endpoint,
        region=region,
        database=database or "postgres",
        username=username or "admin",
    )


# ---------------------------------------------------------------------------
# Global AWS profile discovery / selection (pure helpers)
# ---------------------------------------------------------------------------


def _default_profile_lister() -> ProfileLister:
    """Return a lister backed by botocore's ``available_profiles``.

    ``botocore`` is imported lazily (mirroring the AWS-session convention) so
    importing this module needs no AWS configuration.
    """

    def lister() -> Sequence[str]:
        import botocore.session  # local import: no AWS config needed at import time

        return botocore.session.Session().available_profiles

    return lister


def discover_aws_profiles(
    *, profile_lister: Optional[ProfileLister] = None
) -> list[str]:
    """Return the local named AWS profiles, or ``[]`` if none/undiscoverable.

    The global "AWS profile" selector is shown only when this list is non-empty
    (Connect/Settings UI behavior); an empty list is the selector-not-shown
    condition. Only non-secret profile *names* are returned (Property 7), and
    any discovery failure degrades to an empty list so the Connect screen still
    renders (Requirement 9.5).
    """
    lister = (
        profile_lister if profile_lister is not None else _default_profile_lister()
    )
    try:
        profiles = list(lister())
    except Exception:  # noqa: BLE001  # pylint: disable=broad-except
        # Discovery is best-effort; degrade to no selector.
        return []
    return [name for name in profiles if isinstance(name, str) and name.strip()]


def profile_selector_options(profiles: Sequence[str]) -> list[str]:
    """Return selector options with the env-credential-chain default first.

    The default option maps back to ``None`` (the standard credential chain) via
    :func:`normalize_profile_selection`.
    """
    return [ENV_CREDENTIAL_CHAIN_LABEL, *profiles]


def normalize_profile_selection(value: Optional[str]) -> Optional[str]:
    """Map a selector value to a non-secret profile name, or ``None``.

    The default option (or any blank value) maps to ``None``, meaning the
    standard AWS credential chain is used (Requirement 9.6). Otherwise the
    selected profile name is returned unchanged (it is non-secret -- Property 7).
    """
    if not value or value == ENV_CREDENTIAL_CHAIN_LABEL:
        return None
    return value


def connection_status_badge(verified: bool, failed: bool = False) -> tuple[str, str]:
    """Return the ``(label, Quasar color)`` for a connection's verified state.

    Drives the per-connection status badge on the Connect screen so the verdict
    is scannable at the card level and -- unlike the transient status label and
    notification -- survives a page rebuild (it is derived from the session's
    ``*_verified`` flag and ``*_failure``, not from a one-off text label).
    ``failed``: the last test failed, and nothing was changed since.
    """
    if verified:
        return "Verified", "positive"
    if failed:
        return "Failed", "negative"
    return "Not verified", "grey"


def make_source_engine_factory(
    password: Optional[SecretValue],
    *,
    read_timeout_seconds: Optional[int] = None,
) -> Callable[[SourceConnectionConfig], Engine]:
    """Build an engine factory that injects the in-memory ``password``.

    The returned factory builds the source engine with
    :func:`~dsql_migrator.core.introspector.build_source_engine`, the shared builder of
    read-only source engines: the config's dialect (MySQL or PostgreSQL, selected by
    ``conn.source_type``), the read-only guard, so any introspection or connection test
    performed through it cannot write to the source (Property 1), and the dialect's
    per-session settings. The plaintext password is read from the :class:`SecretValue`
    only there, at connect time, and is never stored on the connection config
    (Property 7).

    ``read_timeout_seconds`` (opt-in) bounds each socket read/write so a
    connected-but-stalled stream raises instead of blocking forever. Pass it for
    the Full Load source stream (bounded keyset pages); leave it ``None`` for
    introspection/validation, whose single long queries must not be killed by a
    per-read deadline.
    """

    def factory(conn: SourceConnectionConfig) -> Engine:
        return build_source_engine(
            conn, password, read_timeout_seconds=read_timeout_seconds
        )

    return factory


def check_source_connection(
    config: SourceConnectionConfig,
    password: Optional[SecretValue],
    *,
    introspector: Optional[SourceIntrospector] = None,
) -> ConnectionResult:
    """Validate the source connection using a read-only-guarded introspector.

    The password is supplied in memory via a per-session engine factory; on
    failure the introspector returns a reason with the credential redacted
    (Requirement 1.4 / 9.2 / Property 7). The same in-memory ``password`` is handed
    to the introspector as the value to redact: the factory's closure is the only
    other place it lives, so the introspector cannot find it on its own.
    """
    introspector = introspector or SourceIntrospector(
        engine_factory=make_source_engine_factory(password)
    )
    return introspector.test_connection(config, redact=password)


def check_target_connection(
    config: TargetConnectionConfig,
    aws_profile: Optional[str] = None,
    *,
    connector_factory: Optional[Callable[[TargetConnectionConfig], DsqlConnector]] = None,
) -> ConnectionResult:
    """Validate the target DSQL connection using an IAM-token connector.

    No password is collected; the connector generates a short-lived IAM token at
    connect time and redacts it from any failure message (Property 7).

    ``aws_profile`` MUST be threaded through so the IAM token is generated under
    the SAME identity the rest of the workflow (Evaluation / Schema Conversion /
    Data Migration) uses; otherwise the test can pass/fail under the env-default
    identity while later steps connect under the selected profile -- a misleading
    "Verified" status (Requirement 9.5/9.7, one credential context).
    """
    connector = (
        connector_factory(config)
        if connector_factory is not None
        else DsqlConnector(config, aws_profile=aws_profile)
    )
    return connector.test_connection()


# Where a prefilled credential value came from, per field. Kept as data + a pure
# function rather than inline UI text so the RULE is testable: the page itself is only
# reachable through a NiceGUI render, and an inline condition could be deleted with every
# assertion still passing on the source text.
_PREFILL_PROVENANCE = {
    "secret": (
        "Prefilled from this deployment: its app stack's SourceSecretArn parameter, the "
        "source secret its task role is granted. Another ARN fails the connection test with "
        "AccessDenied unless the task role is granted that secret too."
    ),
    "endpoint": (
        "Prefilled from this deployment: its app stack's DsqlClusterArn parameter. Aurora "
        "DSQL uses IAM-token auth minted for ONE cluster, so this is the only endpoint the "
        "task role can connect to."
    ),
    "source": (
        "Prefilled from this deployment: its app stack's SourceDbEngine, SourceDbHost and "
        "SourceDbPort parameters."
    ),
}


def prefill_provenance(
    field: str, granted: "Optional[str]", shown: "Optional[str]"
) -> "Optional[str]":
    """The sentence naming where a prefilled value came from, or ``None`` to say nothing.

    Shown only when the value on screen IS the one this deployment's stack declared. That
    matters after "Start over": the reset really does clear the session's own secret id and
    target config, and what the operator then sees is the attestation env var reappearing
    as the LAST fallback -- with nothing saying so, the obvious reading is "the reset did
    not work". It also stays silent when the operator typed something else, where the
    existing wrong-cluster warning is the right message instead.

    ``granted`` empty/``None`` means nothing was declared (not a managed deployment, or the
    parameter is unset), so there is no provenance to state.
    """
    if not granted or not shown or shown != granted:
        return None
    return _PREFILL_PROVENANCE.get(field)


def stored_source_password(
    state: SessionConnectionState,
    defaults: ConnectDefaults,
    *,
    source_type: SourceType,
    host: str,
    port: int,
    username: Optional[str],
) -> Optional[SecretValue]:
    """The password that an empty Password field stands for, or ``None``.

    A password never goes back to the browser (Property 7), so the field always starts
    empty and the server fills it in: the password typed in this session, else the
    ``DB_PASSWORD`` default. Only for the host, port and user name it was entered for,
    because the server that the tool connects to receives it."""
    login = (host, port, username or None)
    config = state.source_config
    if (
        config is not None
        and state.source_password is not None
        and state.source_password_typed
        and login == (config.host, config.port, config.username or None)
    ):
        return state.source_password
    default_login = (
        defaults.source_host,
        defaults.source_port or dialect_for(source_type).default_port,
        # With no DB_USER, any user of that server.
        defaults.source_username or login[2],
    )
    return defaults.source_password if login == default_login else None


def build_connect_page(
    store: SessionStore,
    session_id: str,
    *,
    source_tester: SourceTester = check_source_connection,
    target_tester: TargetTester = check_target_connection,
    profile_lister: Optional[ProfileLister] = None,
    verify_runner: VerifyAccessRunner = run_verify_ai_access,
    secret_resolver: SourceSecretResolver = resolve_source_secret,
    instance_info_fetcher: InstanceInfoFetcher = _default_instance_info_fetcher,
    cluster_name_fetcher: ClusterNameFetcher = _default_cluster_name_fetcher,
    on_next: Optional[Callable[[], None]] = None,
    back_to: Optional[Callable[[], Optional[str]]] = None,
    on_connection_change: Optional[Callable[[], None]] = None,
    defaults: Optional[ConnectDefaults] = None,
    open_ai_scope: Optional[Callable[..., object]] = None,
    ai_post_event: Optional[Callable[..., object]] = None,
    on_state_change: Optional[Callable[[], None]] = None,
    running_load: Optional[Callable[[], Optional[str]]] = None,
) -> None:
    """Render the Connect screen for one session.

    Source/target details are entered separately and validated on demand. The
    source password is kept only in the session's in-memory state; the target
    uses IAM tokens and collects no password. A single optional global AWS
    profile selector is shown only when local named profiles exist, and the
    AI-assist section offers a non-blocking "Verify AI access" preflight.

    A "Next" button advances to the migration workflow, but it is locked until
    BOTH connection tests have succeeded; a failed test (or editing a verified
    connection) re-locks it. ``on_next`` is invoked when the user clicks Next;
    when ``None`` the button still gates on connection readiness but performs no
    navigation (e.g. in tests). ``back_to`` is the title of the screen it opens in a
    restored session, where Evaluation is not what comes next.
    ``on_connection_change`` is invoked whenever the
    verified state flips, so the caller (the sidebar) can refresh the
    workflow-step lock state live. ``defaults`` optionally prefills the form
    fields (dev convenience, e.g. from a local ``.env``); prefilled values are
    not auto-verified, so the user must still run the connection tests.
    ``running_load`` says that another browser session loads the connected cluster now, or
    returns ``None``; it is asked again while the page is open.
    """
    from nicegui import run, ui

    def _note(icon: str, text: str, icon_class: str = "text-gray-500") -> None:
        """Render a compact icon + short-text note row (shared Connect tone).

        Used for section-level guidance across Connect so every explanatory blurb
        scans the same way (small icon + one concise sentence) instead of long
        stacked gray paragraphs. Field-level hints stay as plain ``text-xs``.
        """
        with ui.row().classes("items-start gap-2 no-wrap w-full"):
            ui.icon(icon).classes(f"{icon_class} text-base mt-0.5")
            ui.label(text).classes("text-sm text-gray-600")

    def _section_header(icon: str, title: str, badge):
        """Section header via the shared design system (see ui.design).

        Thin adapter so this page's call sites keep their (icon, title, badge)
        shape; the AWS-console header band itself lives in one place.
        """
        return section_header(ui, icon=icon, title=title, badge=badge)

    def _info_callout(header: str, body: str) -> None:
        """Info callout via the shared design system (Cloudscape "Alert", info tone)."""
        render_notice(ui, tone="info", header=header, body=body)

    state = store.get_or_create(session_id)
    # Dev-only prefill values (blank/normal defaults when not provided).
    d = defaults or ConnectDefaults()

    def _open_conn_error_ai(*, side: str, coordinates: str, detail: str) -> None:
        # Deep-link the persistent AI panel to help diagnose a FAILED connection test.
        # Gated on AI Assist being set up (the same gate the rest of the AI feature
        # uses): when it is off, or the panel is not wired, this is a no-op and no
        # "Ask AI" affordance is shown. Credential-free: only the non-secret
        # coordinates + the tool's credential-free failure detail reach the model
        # (Property 7).
        if open_ai_scope is None or not ai_is_usable(state):
            return
        from dsql_migrator.core.assessment_strategist import (
            AssessmentStrategist,
            build_connection_error_chat_system,
            source_engine_word,
        )

        engine = source_engine_word(_engine.get("type"))
        if side == "source":
            label = f"source ({engine})"
        else:
            label = "target (Aurora DSQL)"
        system = build_connection_error_chat_system(
            side=side, coordinates=coordinates, error_message=detail,
            source_engine=engine,
        )

        def strategist_now() -> "AssessmentStrategist":
            # Resolved per SEND, not when the scope opens: the app-wide panel keeps this
            # streamer while the scope stays open, so a strategist built here would keep
            # answering -- and latching denials -- with the Bedrock model / region / AWS
            # profile of THIS moment after the operator switched to a verified one.
            return AssessmentStrategist(
                state.ai_assist, aws_profile=getattr(state, "aws_profile", None),
                source_engine=engine,
            )

        open_ai_scope(
            scope_id=f"connect:{side}",
            title="AI DBA",
            subtitle=f"Connect · {label}",
            chip=f"Connect · {label}",
            seed_question=(
                f"The {label} connection test failed with the error shown. Why did it "
                "fail, and how do I fix it?"
            ),
            streamer=lambda messages, on_delta: strategist_now().stream_chat(
                system, messages, on_delta
            ),
        )

    def _reflect_conn_test(
        container: object, *, side: str, success: bool, coordinates: str, detail: str
    ) -> None:
        # Hybrid AI reflection of a connection test (see the design note in the AI
        # panel): AUTO-RECORD the outcome into the AI activity feed -- a deterministic
        # event, NO model call, so the AI window always reflects what happened -- and,
        # on a FAILURE with AI set up, offer a ONE-CLICK "Ask AI to help fix this"
        # affordance that actually invokes the model (paid reasoning stays explicit).
        if side == "source":
            _word = dialect_for(_engine["type"]).engine_display_name
            label = f"Source ({_word})"
        else:
            label = "Target (Aurora DSQL)"
        if ai_post_event is not None:
            # post_event self-gates on AI being enabled; no-op otherwise.
            if success:
                ai_post_event(text=f"{label} connection verified", status="success")
            else:
                ai_post_event(text=f"{label} connection test failed", status="error")
        if getattr(container, "is_deleted", False):
            return
        container.clear()  # type: ignore[attr-defined]
        if success or open_ai_scope is None or not ai_is_usable(state):
            return
        with container:  # type: ignore[attr-defined]
            ui.button(
                "Ask AI to help fix this",
                icon="auto_awesome",
                on_click=lambda: _open_conn_error_ai(
                    side=side, coordinates=coordinates, detail=detail
                ),
            ).props("flat dense no-caps color=indigo-6")

    # The form is a view of the session's connection state: when a connection was
    # already entered this session, prefill the (non-secret) fields from it so
    # returning to Connect (e.g. just to toggle AI assist) shows the real, still
    # verified connection instead of blank defaults -- the user does not have to
    # re-enter or re-test. The password is never sent back to the browser (Property 7, see
    # stored_source_password); a prior successful test stays valid regardless.
    _sc = state.source_config
    _tc = state.target_config

    def _eff(value: object, fallback: object) -> object:
        return value if value not in (None, "") else fallback

    # What this deployment was given for its source is the LAST fallback, like the granted
    # cluster below: a session with a source of its own (a restored one too) keeps it, and a
    # developer's DB_* values win.
    _own_source = _sc is not None or getattr(state, "restored_source_type", None) is not None
    _deployed = None if _own_source or d.source_host else load_deployment_source()
    _granted_secret = granted_source_secret_arn()
    _use_granted_secret = bool(_granted_secret) and not (
        _own_source or d.source_host or d.source_username or d.source_password
    )

    def _prefill(source_type: SourceType) -> tuple[str, int]:
        """The host and port the page fills in for an engine: the deployment's source belongs
        to one engine, and the other one starts empty, on its default port."""
        default_port = dialect_for(source_type).default_port
        if _deployed is None or _deployed.engine != source_type.value:
            return "", default_port
        return _deployed.host, _deployed.port or default_port

    # Resolve the effective source engine up front (live config, else the restored
    # snapshot's type, else the deployment's, else MySQL) so the Port PREFILL uses the RIGHT
    # default. Keying
    # the fallback on MySQL's 3306 left a restored PostgreSQL session showing 3306 even
    # though the PostgreSQL tile was selected -- and because the port field then reads
    # `src_port or <engine default>` (src_port=3306 is truthy), the engine-aware default
    # at the field never took over. This is the SAME resolution `_engine["type"]` uses,
    # the operator's current pick first: without it, picking PostgreSQL and reloading (or
    # opening a second tab) kept the PostgreSQL tile but put the Port back to 3306 (G146).
    _resolved_source_type = (
        getattr(state, "source_engine_choice", None)
        or getattr(_sc, "source_type", None)
        or getattr(state, "restored_source_type", None)
        or (SourceType(_deployed.engine) if _deployed else SourceType.MYSQL)
    )
    _prefill_host, _prefill_port = _prefill(_resolved_source_type)
    src_host = _eff(getattr(_sc, "host", None), d.source_host or _prefill_host)
    src_port = _eff(getattr(_sc, "port", None), d.source_port or _prefill_port)
    src_database = _eff(getattr(_sc, "database", None), d.source_database)
    src_username = _eff(getattr(_sc, "username", None), d.source_username)
    # The ONE cluster this deployment's task role can connect to, attested by the
    # template (it cannot be observed from inside the container). Used as the LAST
    # fallback only: a live session's own target and an explicit configured default both
    # still win, so this never overrides what the operator already chose -- it just stops
    # the field starting empty on a managed deployment where exactly one endpoint works.
    _granted_endpoint = granted_dsql_cluster_endpoint()
    tgt_endpoint = _eff(
        getattr(_tc, "cluster_endpoint", None),
        d.target_endpoint or _granted_endpoint or "",
    )
    # Parsed from the endpoint the field actually starts with: the configured default OR the
    # granted one. Parsing only the configured default left the region blank beside a
    # prefilled granted endpoint, and Test target connection failed until it was typed.
    tgt_region = _eff(
        getattr(_tc, "region", None),
        d.target_region or parse_region_from_endpoint(str(tgt_endpoint or "")) or "",
    )
    # No tgt_database default: Aurora DSQL's single database ("postgres") is fixed
    # by build_target_config, so the form has no database field.
    tgt_username = _eff(getattr(_tc, "username", None), d.target_username or "admin")

    # Seed the AI-assist model id / region from the environment default
    # (BEDROCK_MODEL_ID / BEDROCK_REGION), so the form shows what the deployment
    # configured without overriding any user change.
    #
    # The test is per-FIELD: the model id is seeded while it still holds the app's built-in
    # default, and the region while it is unset. Comparing the whole config to
    # AiAssistConfig() instead -- as this did -- meant that merely flipping the Enable
    # switch made the config unequal and silently blocked the seed on every later render,
    # so a deployment that set BEDROCK_MODEL_ID could still end up invoking the app's
    # built-in default. That is invisible until Bedrock rejects the call, because the IAM
    # scope is derived from the deployment's value, not the app's.
    if d.bedrock_model_id and state.ai_assist.model_id == DEFAULT_BEDROCK_MODEL_ID:
        state.set_ai_assist(
            state.ai_assist.model_copy(update={"model_id": d.bedrock_model_id})
        )
    if d.bedrock_region and state.ai_assist.region is None:
        state.set_ai_assist(
            state.ai_assist.model_copy(update={"region": d.bedrock_region})
        )

    # The Next button/hint are created at the bottom; these closures update the
    # gate from the test and input handlers without a forward reference.
    next_button = None
    next_hint = None
    # Per-connection status badges (created in each card); updated from state so
    # the verified verdict survives a page rebuild (unlike the status label).
    source_badge = None
    target_badge = None
    # Per card: where its last failed test is explained, and the "Ask AI" row for it. What is
    # drawn there is kept, so that typing in a field does not draw it again.
    failure_boxes: dict = {}
    drawn_failures: dict = {}
    # Track readiness so on_connection_change fires only on an actual change.
    last_ready = {"value": state.connection_ready()}

    async def run_busy(
        button: object,
        action: Callable[[], object],
        *,
        enabled_after: Optional[Callable[[], bool]] = None,
    ) -> None:
        """Run an async ``action`` while ``button`` shows a busy/disabled state.

        Prevents a double-submit of a connection/AI test and gives a visible
        in-progress cue. The button is restored in ``finally`` unless the page
        was rebuilt while awaiting (the element is then deleted -- NiceGUI #3028):
        re-enabled, or -- with ``enabled_after`` -- set to whatever that predicate
        says NOW (the Verify AI access button follows the AI Assist switch, which
        may have been turned off while the check ran).

        Busy cue is the disabled state, NOT Quasar's button ``loading`` prop: the
        loading spinner overlays the button's border and reads as a "spinning
        border" artifact (especially on outline/flat buttons). Disabling the
        button is the artifact-free in-progress indicator we use app-wide.
        """
        button.disable()  # type: ignore[attr-defined]
        try:
            result = action()
            if inspect.isawaitable(result):
                await result
        finally:
            if not getattr(button, "is_deleted", False):
                if enabled_after is None:
                    button.enable()  # type: ignore[attr-defined]
                else:
                    button.set_enabled(bool(enabled_after()))  # type: ignore[attr-defined]

    def show_failure(side: str, failure: Optional[ConnectionResult]) -> None:
        """Explain the last failed test of a card; nothing once there is none."""
        if side not in failure_boxes or drawn_failures.get(side) is failure:
            return
        box, ai_help = failure_boxes[side]
        if box.is_deleted:
            return
        drawn_failures[side] = failure
        box.clear()
        box.set_visibility(failure is not None)
        if failure is None:
            ai_help.clear()
            return
        with box:
            render_notice(
                ui,
                tone="error",
                header=failure.header or "The connection failed",
                body=failure.body or failure.detail,
            )
            if failure.driver_text:
                with ui.expansion("Details").classes("w-full text-sm").props("dense"):
                    render_code(ui, failure.driver_text, language="text")

    def next_label() -> str:
        title = back_to() if back_to is not None else None
        return f"Back to {title}" if title else "Next: Evaluation"

    def update_next_state() -> None:
        """Enable Next only when both connections are verified; else lock it."""
        ready = state.connection_ready()
        # Refresh each card's status badge, and why its last test failed, from the session.
        for side, badge, verified, failure in (
            ("source", source_badge, state.source_verified, state.source_failure),
            ("target", target_badge, state.target_verified, state.target_failure),
        ):
            if badge is not None:
                label, color = connection_status_badge(verified, failure is not None)
                badge.set_text(label)
                badge.props(f"color={color}")
            show_failure(side, failure)
        if next_button is not None and next_hint is not None:
            next_button.set_text(next_label())
            next_button.set_enabled(ready)
            next_hint.set_text(
                "Source and target connections verified. You can continue."
                if ready
                else "Test the source and target connections successfully to "
                "unlock the next step."
            )
        # Notify the sidebar to refresh its step lock state, but only when the
        # readiness actually changed (avoids churn on every keystroke).
        if on_connection_change is not None and ready != last_ready["value"]:
            last_ready["value"] = ready
            on_connection_change()

    def invalidate_source(_event: object = None) -> None:
        """Re-lock Next when the source details change (must be re-tested)."""
        state.set_source_verified(False)
        update_next_state()

    def invalidate_target(_event: object = None) -> None:
        """Re-lock Next when the target details change (must be re-tested)."""
        state.set_target_verified(False)
        update_next_state()

    def ask_to_test_again(side: str, status: object) -> None:
        """Say that a test does not count: what it was about was changed meanwhile, in this
        tab or in another one of the session, so the card is drawn from the session too."""
        if status.is_deleted:  # type: ignore[attr-defined]
            return
        status.set_text(  # type: ignore[attr-defined]
            f"The {side} connection or the AWS profile was changed during this test. "
            "Test it again."
        )
        status.classes(  # type: ignore[attr-defined]
            replace=f"text-sm {INLINE_HINT_TEXT['warning']}"
        )
        update_next_state()

    with ui.column().classes("w-full max-w-3xl gap-4"):
        ui.label("Connect").classes("text-2xl font-bold")

        # First-run orientation: a brand-new user lands here with no context.
        # Collapsed by default so it never slows a returning user.
        with ui.expansion(
            "New here? What this tool does & the steps ahead", icon="help_outline"
        ).classes(f"w-full {EXPANSION_PANEL_CLASSES}"):
            ui.label(
                "This tool migrates a MySQL or PostgreSQL database (RDS / Aurora) to "
                "Amazon Aurora DSQL. You connect both ends here, then move through "
                "five steps:"
            ).classes("text-sm text-gray-600")
            ui.label(
                "1. Evaluation — read-only compatibility assessment of your schema.\n"
                "2. Schema Conversion — review/apply the converted DDL on DSQL.\n"
                "3. Data Migration — choose Full Load (one-shot copy) or add CDC "
                "(continuous streaming for a near-zero-downtime cutover), then run it.\n"
                "4. Validation — compare the migrated target against the source.\n"
                "5. Cut over — the runbook for switching your application to DSQL."
            ).classes("text-sm text-gray-600 whitespace-pre-line")
            # AWS-console-style info callout (tinted, bordered, info icon + bold
            # header) so the glossary reads as a deliberate "good to know" panel,
            # not a faint afterthought.
            _info_callout(
                "Terms to know",
                'A "watermark" is the exact source position the snapshot captured, '
                "so CDC can resume from it with no gap or duplicate. "
                '"CDC" = Change Data Capture (streaming ongoing changes).',
            )

        # One-line, low-weight reassurance (Property 7). Kept compact (inline hint,
        # not a full note row) so the primary Source/Target inputs stay near the
        # top instead of being pushed down by stacked guidance.
        inline_hint(
            ui,
            "Credentials are kept only in memory for this session — never written "
            "to logs, reports, or job state.",
            tone="neutral",
            classes="text-xs flex items-center gap-1",
        )

        # The optional AWS-profile selector is rendered just above the Target card
        # (see below), where it actually applies (DSQL token, Secrets Manager,
        # Bedrock); MySQL source auth does not use it. Discover profiles once here.
        profiles = discover_aws_profiles(profile_lister=profile_lister)

        def _render_aws_profile_card() -> None:
            """Render the optional global AWS-profile selector (when profiles exist).

            Placed next to the Target/AWS-auth context rather than at the very top:
            it is the credential identity for ALL AWS calls (DSQL token, Secrets
            Manager, Bedrock) (Requirements 9.5, 9.6, 9.8), but MySQL source auth
            does not use it, so leading with it confused the Source→Target flow.
            Collapsed by default; only the non-secret profile name is stored
            (Property 7).
            """
            if not profiles:
                return
            with ui.card().classes("w-full"):
                _section_header("badge", "AWS profile (optional)", None)
                with ui.expansion(
                    "Choose the AWS identity for DSQL, Secrets Manager & Bedrock"
                ).classes("w-full").props("dense"):
                    _note(
                        "key",
                        "Applies to all AWS calls (DSQL token, Secrets Manager, "
                        "Bedrock). Default is your environment credential chain; "
                        "cross-account is handled by the profile's ~/.aws/config.",
                    )
                    current_profile = state.aws_profile or ENV_CREDENTIAL_CHAIN_LABEL

                    def on_profile_change(event: object) -> None:
                        selected = normalize_profile_selection(
                            getattr(event, "value", None)
                        )
                        state.set_aws_profile(selected)
                        chosen = selected or "environment credential chain"
                        ui.notify(f"Using AWS profile: {chosen}.", type="positive")
                        # The profile is DURABLE now, so persist immediately: a page
                        # rebuild while the session is still "fresh" re-applies the
                        # snapshot's profile and would silently revert this switch (the
                        # same lost-change hazard the AI toggle has below).
                        refresh_ai_status()  # the switch just invalidated any verdict
                        # The connections were tested with the other identity. A source that
                        # logs in with a password does not use it.
                        invalidate_target()
                        if source_auth_method.value == AUTH_METHOD_SECRET:
                            invalidate_source()
                        if on_state_change is not None:
                            on_state_change()

                    ui.select(
                        profile_selector_options(profiles),
                        value=current_profile,
                        label="AWS profile",
                        on_change=on_profile_change,
                    ).classes("w-full")

        # --- Source engine: which database engine to migrate FROM ----------
        # Chosen ABOVE the source card because it drives the port default, the
        # Database-field guidance, and the source dialect (MySQL vs PostgreSQL).
        # Aurora-vs-RDS is NOT a choice here -- it is auto-detected from the
        # endpoint/version (infer, don't ask).
        # Seed from the live source config if present, else the non-secret engine hint
        # recovered from a snapshot restore (so a PG operator resuming a restored
        # workbench is not reset to the MySQL default), else the deployment's, else MySQL.
        # The operator's CURRENT pick wins, then the live config, then the snapshot hint.
        # The pick has to come first: with an already-verified config of the other engine
        # on the session, seeding from ``source_config`` reverted the tile on the next
        # rebuild and brought that engine's host/port/database back with it -- and nothing
        # re-locks the journey (the workflow latch is one-way), so Schema Conversion stayed
        # openable against the wrong dialect. This project has already shipped that bug
        # once ("converted a PostgreSQL source with the MySQL dialect, and applied it").
        _engine = {
            "type": getattr(state, "source_engine_choice", None)
            or getattr(state.source_config, "source_type", None)
            or getattr(state, "restored_source_type", None)
            or (SourceType(_deployed.engine) if _deployed else SourceType.MYSQL)
        }

        def _db_field_hint(source_type: SourceType) -> str:
            if source_type is SourceType.POSTGRES:
                return (
                    'hint="PostgreSQL connects to ONE database -- enter the DATABASE '
                    "name, not a schema name (blank uses the role's default "
                    'database)."'
                )
            return (
                'hint="Empty assesses the whole cluster; set it to scope to a '
                'single database."'
            )

        def on_engine_change(value: str) -> None:
            new_type = SourceType(value)
            if new_type is _engine["type"]:
                return  # radio_tiles fires on re-select too; ignore a no-op
            old_host, old_port = _prefill(_engine["type"])
            new_host, new_port = _prefill(new_type)
            _engine["type"] = new_type
            # Record it on the SESSION, not only in this builder-local dict: the dict dies
            # with the render, which is what reverted the pick.
            if hasattr(state, "set_source_engine_choice"):
                state.set_source_engine_choice(new_type)
            # Move the port to the new engine's default UNLESS the user typed a custom
            # one (mirror on_endpoint_change's don't-clobber guard). The same for the host:
            # the deployment's is not shown as the other engine's.
            if int(source_port.value or 0) == old_port:
                source_port.set_value(new_port)
            if (source_host.value or "") == old_host:
                source_host.set_value(new_host)
            # Remove-then-add so the new hint REPLACES the old one (a bare
            # ``.props('hint=...')`` can leave the previous hint alongside the new).
            source_database.props(remove="hint")
            source_database.props(_db_field_hint(new_type))
            invalidate_source()  # a different source engine invalidates any prior test
            # radio_tiles renders the selected styling from its `selected` arg, so
            # re-render the tiles to reflect the new choice (the Connect form has no
            # refreshable of its own; this local one keeps the selection in sync).
            _engine_tiles.refresh()

        with ui.card().classes("w-full"):
            _section_header("dns", "Source engine", None)

            @ui.refreshable
            def _engine_tiles() -> None:
                radio_tiles(
                    ui,
                    [
                        ("mysql", "storage", "MySQL",
                         "Migrate from RDS / Aurora MySQL."),
                        ("postgres", "storage", "PostgreSQL",
                         "Migrate from RDS / Aurora PostgreSQL."),
                    ],
                    label="Source engine",
                    selected=_engine["type"].value,
                    on_select=on_engine_change,
                )

            _engine_tiles()

        # --- Source: RDS / Aurora connection ------------------------------
        with ui.card().classes("w-full"):
            source_badge = _section_header(
                "storage",
                "Source (RDS / Aurora)",
                connection_status_badge(state.source_verified),
            )
            with ui.row().classes("w-full gap-4 no-wrap items-start"):
                source_host = ui.input("Host", value=src_host or "").classes("grow")
                source_port = ui.number(
                    "Port",
                    value=src_port or dialect_for(_engine["type"]).default_port,
                    format="%d",
                ).classes("w-28")
            if _deployed is not None:
                _source_note = inline_hint(ui, _PREFILL_PROVENANCE["source"], tone="info")

                def show_source_note(_event: object = None) -> None:
                    # Only beside the host it is about, which can be edited or cleared.
                    _source_note.set_visibility(
                        prefill_provenance(
                            "source", _prefill(_engine["type"])[0], source_host.value
                        )
                        is not None
                    )

                source_host.on_value_change(show_source_note)
                show_source_note()
            source_require_tls = ui.switch(
                "Require TLS",
                # A restored source has no password yet and must be tested again, so
                # DB_REQUIRE_TLS applies to it; a choice tested in this session wins.
                value=(_sc is not None and _sc.require_tls)
                or (state.source_password is None and d.source_require_tls),
            )
            inline_hint(
                ui,
                "On: connect only over TLS. Off: use TLS when the source offers it, otherwise "
                "connect unencrypted. The server certificate is not verified. CDC uses this "
                "setting from the next Start CDC: if CDC is running, Stop CDC first.",
            )
            # The "optional / scope" guidance lives on the field itself (Quasar
            # ``hint``) so it reads as part of the Database input, not as a separate
            # gray line below it. The hint is engine-aware (see _db_field_hint).
            source_database = ui.input(
                "Database", value=src_database or ""
            ).classes("w-full").props(_db_field_hint(_engine["type"]))

            # Authentication method: type a username/password, or resolve both
            # from an AWS Secrets Manager secret (e.g. an RDS/Aurora managed
            # secret). The secret is read with the AWS profile selected above, so
            # no password is typed or held beyond this session (Property 7).
            ui.label("Authentication").classes("text-sm font-medium")
            # A recorded secret reference IS the operator's auth choice, so seed from it
            # rather than from a literal: the screen is rebuilt on every render, so
            # leaving Connect and coming back reverted a Secrets-Manager session to
            # username/password even though the chosen secret was still on the session.
            # Before there is a choice: the secret this deployment was given for its source.
            source_auth_method = ui.radio(
                [AUTH_METHOD_PASSWORD, AUTH_METHOD_SECRET],
                value=(
                    AUTH_METHOD_SECRET
                    if getattr(state, "source_secret_id", None) or _use_granted_secret
                    else AUTH_METHOD_PASSWORD
                ),
            ).props("inline")

            manual_auth = ui.row().classes("w-full gap-4 no-wrap items-start")
            with manual_auth:
                source_username = ui.input(
                    "Username", value=src_username or ""
                ).classes("w-1/2")
                # NEVER give this field a value: NiceGUI sends the value of every input to
                # the browser each time the page is built, in clear text.
                source_password = ui.input(
                    "Password", password=True, password_toggle_button=True
                ).classes("w-1/2")
                if stored_source_password(
                    state,
                    d,
                    source_type=_engine["type"],
                    host=str(src_host or ""),
                    port=int(src_port or 0),
                    username=str(src_username or ""),
                ):
                    source_password.props(
                        'hint="A password is already set. Leave this empty to use it, unless '
                        'you change the host, port or user name."'
                    )

            secret_auth = ui.column().classes("w-full gap-2")
            with secret_auth:
                # A managed deployment can read exactly ONE secret -- the app stack's
                # SourceSecretArn -- because that parameter is what generates the
                # GetSecretValue grant. The app cannot read its own role, so the
                # template attests the ARN in an env var. Say so BEFORE the operator
                # types an ARN this deployment will refuse: prefill the one that
                # works, or state plainly that none was granted. (``None`` = not a
                # managed deployment, so say nothing and let the field stay blank.)
                if _granted_secret == "":
                    render_notice(
                        ui,
                        tone="warning",
                        header="This deployment cannot read any secret",
                        body=(
                            "Its app stack's SourceSecretArn parameter is empty, so no "
                            "Secrets Manager read permission was created. Use a username "
                            "and password below, or update the stack with SourceSecretArn "
                            "set to the secret you want to use."
                        ),
                    )
                # The ARN example lives on the field as a Quasar ``hint`` (gray,
                # below the field) so it stays visible WHILE typing -- a reference
                # for the expected format, unlike a placeholder that vanishes on
                # the first keystroke.
                source_secret_id = ui.input(
                    "Secrets Manager secret ARN or name",
                    # The session's own recorded reference first -- restoring the radio
                    # while leaving this blank would just move the dead end (the next test
                    # would resolve an empty secret id). The granted ARN stays as the
                    # first-time default.
                    value=getattr(state, "source_secret_id", None) or _granted_secret or "",
                    placeholder="arn:aws:secretsmanager:us-east-1:...:secret:my-db",
                ).props(
                    "hint=\"Example: arn:aws:secretsmanager:us-east-1:123456789012"
                    ":secret:my-db-AbCdEf  (a bare name also works)\""
                ).classes("w-full")
                ui.label(
                    "Secret must hold 'username' and 'password' (RDS/Aurora "
                    "style). Resolved at test time with the AWS profile above and "
                    "kept only in memory; region comes from the ARN when given."
                ).classes("text-xs text-gray-500")
                # WHERE a prefilled value came from. Without this the field looks like
                # leftover state -- after Start over (which really does clear the session's
                # own secret id) the deployment's declared ARN reappears as the fallback,
                # and an operator reasonably reads that as "the reset did not work".
                _secret_note = prefill_provenance(
                    "secret",
                    _granted_secret,
                    getattr(state, "source_secret_id", None) or _granted_secret or "",
                )
                if _secret_note:
                    inline_hint(ui, _secret_note, tone="info")

            source_status = ui.label().classes("text-sm")
            source_failure_box = ui.column().classes("w-full gap-1")
            source_failure_box.set_visibility(False)

            def on_auth_method_change(_event: object = None) -> None:
                # Show only the inputs for the chosen method, and re-lock Next so
                # the user re-tests after switching credentials.
                use_secret = source_auth_method.value == AUTH_METHOD_SECRET
                manual_auth.set_visibility(not use_secret)
                secret_auth.set_visibility(use_secret)
                # Only invalidate on an actual user change (``_event`` present),
                # not the initial visibility setup on (re)build -- otherwise just
                # reopening Connect (e.g. to toggle AI assist) would wipe a prior
                # successful source test and force a needless re-check.
                if _event is not None:
                    invalidate_source()

            source_auth_method.on_value_change(on_auth_method_change)
            # Set the initial visibility for the default method.
            on_auth_method_change()

            # Editing any source field invalidates a prior successful test, so
            # the Next gate cannot pass with untested credentials.
            for _source_input in (
                source_host,
                source_port,
                source_require_tls,
                source_database,
                source_username,
                source_password,
                source_secret_id,
            ):
                _source_input.on_value_change(invalidate_source)

            def fail_source(header: str, body: str) -> None:
                """Show why the test could not run, and re-lock the Next gate."""
                if not source_status.is_deleted:
                    source_status.set_text("")
                state.set_source_verified(
                    False, ConnectionResult(success=False, header=header, body=body)
                )
                update_next_state()

            async def on_test_source() -> None:
                state.source_failure = None
                update_next_state()
                source_status.classes(replace="text-sm")  # not the color of the last result
                use_secret = source_auth_method.value == AUTH_METHOD_SECRET
                # The identity that reads the secret is the one that checks the host.
                aws_profile = state.aws_profile
                secret_id = ""
                # Read once: the host checked below must be the host that gets the password,
                # and the field can change while the secret is read.
                host_value = (source_host.value or "").strip()
                if use_secret:
                    secret_id = (source_secret_id.value or "").strip()
                    source_status.set_text("Resolving secret...")
                    # For a bare secret NAME (no region in the id), resolve it in the
                    # source DB's region (parsed from the source host) rather than the
                    # session's default region -- a profile whose default region differs
                    # would otherwise return ResourceNotFound for a secret that exists.
                    # A full ARN carries its own region and ignores this.
                    from dsql_migrator.core.rds_metadata import parse_rds_region

                    secret_region = parse_rds_region(host_value)

                    def _read_secret() -> tuple:
                        refusal = secret_host_refusal(host_value, aws_profile)
                        if refusal:
                            raise SecretResolutionError(refusal)
                        return secret_resolver(secret_id, aws_profile, region=secret_region)

                    try:
                        username_value, password = await run.io_bound(_read_secret)
                    except SecretResolutionError as exc:
                        # It can name the host as it was entered.
                        fail_source(
                            "The source secret could not be used", redact_credentials(str(exc))
                        )
                        return
                    except Exception:  # noqa: BLE001  # pylint: disable=broad-except
                        # Unexpected failure: degrade gracefully in the UI.
                        fail_source(
                            "The source secret could not be used",
                            "Check the ARN or name of the secret, its region and the AWS "
                            "permissions of this app.",
                        )
                        return
                else:
                    username_value = (source_username.value or "").strip() or None
                    password = (
                        SecretValue(source_password.value)
                        if source_password.value
                        else None
                    )

                try:
                    config = build_source_config(
                        host=host_value,
                        port=int(source_port.value or 0),
                        database=(source_database.value or "").strip(),
                        username=username_value,
                        source_type=_engine["type"],
                        require_tls=bool(source_require_tls.value),
                    )
                except (ValueError, TypeError):
                    fail_source(
                        "Check the source fields",
                        "Enter each part in its own field: only the host name as the Host, "
                        "not a connection URL, and a port between 1 and 65535.",
                    )
                    return
                if not use_secret and password is None:
                    password = stored_source_password(
                        state,
                        d,
                        source_type=config.source_type,
                        host=config.host,
                        port=config.port,
                        username=config.username,
                    )
                    if password is None and (state.source_password or d.source_password):
                        fail_source(
                            "Enter the source password",
                            "A password that is already set is used only for the host, port "
                            "and user name it was entered for.",
                        )
                        return

                # Keep credentials in memory for this session only.
                state.set_source(
                    config,
                    password,
                    secret_id=secret_id if use_secret else None,
                    password_typed=not use_secret,
                )

                source_status.set_text("Testing source connection...")
                result = await run.io_bound(source_tester, config, password)
                log_activity(
                    ActivityCategory.CONNECTION,
                    "test source connection",
                    status=(
                        ActivityStatus.SUCCESS
                        if result.success
                        else ActivityStatus.FAILURE
                    ),
                    target=f"{config.host}/{config.database}",
                    detail=result.detail,
                )
                # The verdict is about this config and, for a secret, this AWS profile. Both
                # can change meanwhile: the config in another tab of the session.
                if state.source_config is not config or (
                    use_secret and state.aws_profile != aws_profile
                ):
                    ask_to_test_again("source", source_status)
                    return
                # Record the verdict before any UI update (state is always safe).
                state.set_source_verified(
                    result.success, None if result.success else result
                )
                # Capture the source server version (e.g. Aurora MySQL version)
                # for the overview diagram; None on failure.
                state.set_source_version(
                    result.server_version,
                    result.engine_version,
                    result.aurora_version,
                )
                # Best-effort RDS instance class (e.g. db.r6g.large) for the
                # diagram; only attempted on success and ignored on any error.
                if result.success:
                    info = await run.io_bound(
                        instance_info_fetcher, config, state.aws_profile
                    )
                    if state.source_config is not config or not state.source_verified:
                        ask_to_test_again("source", source_status)
                        return
                    state.set_source_instance_class(
                        info.instance_class if info is not None else None
                    )
                # The page may have been rebuilt while awaiting; skip UI updates
                # on a deleted element to avoid touching a stale slot (NiceGUI
                # #3028). The rebuilt page reflects the persisted state.
                if source_status.is_deleted:
                    return
                # A failure is explained in the box below (update_next_state).
                source_status.set_text(result.detail if result.success else "")
                source_status.classes(replace=f"text-sm {INLINE_HINT_TEXT['success']}")
                if result.success:
                    ui.notify(result.detail, type="positive")
                _reflect_conn_test(
                    source_ai_help,
                    side="source",
                    success=result.success,
                    coordinates=(
                        f"{dialect_for(config.source_type).engine_display_name} "
                        f"host={config.host} port={config.port} "
                        f"database={config.database or '(not set)'}"
                    ),
                    detail=result.detail,
                )
                update_next_state()

            source_test_button = ui.button("Test source connection").props("outline")
            source_test_button.on_click(
                lambda: run_busy(source_test_button, on_test_source)
            )
            # Holder for the on-failure "Ask AI to help fix this" affordance (shown
            # only when a test fails and AI Assist is set up); populated per test.
            source_ai_help = ui.row().classes("w-full q-mt-xs")
            failure_boxes["source"] = (source_failure_box, source_ai_help)

        # The optional global AWS-profile selector sits here -- directly above the
        # Target, where the AWS identity is actually used (DSQL token, and below it
        # Secrets Manager / Bedrock) -- not at the very top above the Source.
        _render_aws_profile_card()

        # --- Target: Aurora DSQL ------------------------------------------
        with ui.card().classes("w-full"):
            target_badge = _section_header(
                "cloud",
                "Target (Aurora DSQL)",
                connection_status_badge(state.target_verified),
            )
            # Before-you-connect prerequisite (action-required) -> a real alert box,
            # not faint gray text, so it is not missed: the cluster is NOT created
            # here and the identity must already be authorized. Of no use once there is an
            # endpoint.
            cluster_needed = ui.column().classes("w-full")
            cluster_needed.set_visibility(not tgt_endpoint)
            with cluster_needed:
                render_notice(
                    ui,
                    tone="warning",
                    header="The DSQL cluster must already exist",
                    body=(
                        "Create the cluster in the Aurora DSQL console, copy its "
                        "endpoint below, and make sure your identity holds "
                        "dsql:DbConnectAdmin on it before you connect."
                    ),
                )
            # IAM access model in one compact line (no password != open access):
            # auth uses short-lived IAM tokens via the AWS profile / credential
            # chain, gated by that identity's permissions (Req 9.5/9.7/9.9).
            _note(
                "vpn_key",
                "Short-lived IAM token auth (no password): the AWS profile / "
                "credential chain needs dsql:DbConnect[Admin] on this cluster; "
                "for a specific role use a named profile with role_arn.",
            )
            with ui.row().classes("items-center gap-3 no-wrap"):
                ui.link(
                    "Create an Aurora DSQL cluster",
                    "https://docs.aws.amazon.com/aurora-dsql/latest/userguide/getting-started.html",
                    new_tab=True,
                ).classes("text-xs")
                ui.link(
                    "Configure an AWS profile or IAM role",
                    "https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-role.html",
                    new_tab=True,
                ).classes("text-xs")
            target_endpoint = ui.input(
                "Cluster endpoint", value=tgt_endpoint or ""
            ).classes("w-full")
            # Same reason as the secret field above: after Start over this reappears from
            # the stack parameter, not from session state.
            _endpoint_note = prefill_provenance(
                "endpoint", _granted_endpoint, tgt_endpoint
            )
            if _endpoint_note:
                inline_hint(ui, _endpoint_note, tone="info")
            if _granted_endpoint and tgt_endpoint != _granted_endpoint:
                # The operator is pointing somewhere this deployment cannot authenticate
                # to. DSQL is IAM-token auth and the token is minted for ONE cluster ARN
                # (the stack's DsqlClusterArn), so say it here rather than after a round
                # trip that returns "not authorized to perform dsql:DbConnectAdmin" and
                # sends them to a task role they cannot edit.
                render_notice(
                    ui,
                    tone="warning",
                    header="This deployment can only connect to one DSQL cluster",
                    body=(
                        f"Its app stack grants {_granted_endpoint}. A different endpoint "
                        "will fail with an IAM authorization error — connect to that "
                        "cluster, or update the stack's DsqlClusterArn parameter."
                    ),
                )
            target_region = ui.input(
                "AWS region",
                value=tgt_region or "",
            ).classes("w-full")
            # Aurora DSQL exposes a single database ("postgres"); show it read-only
            # so the destination is explicit, but it is not user-editable. The
            # value is fixed by build_target_config (no input is read from here).
            # The "why it's fixed" note lives on the field as a Quasar ``hint``
            # (a read-only field is always populated, so a placeholder would never
            # show -- a persistent hint is the right fit here).
            ui.input("Database", value="postgres").props(
                "readonly hint=\"Aurora DSQL has a single database -- migration "
                "always targets 'postgres'. This field is read-only.\""
            ).classes("w-full")
            target_username = ui.input(
                "Username", value=tgt_username or "admin"
            ).classes("w-full")
            target_status = ui.label().classes("text-sm")
            target_failure_box = ui.column().classes("w-full gap-1")
            target_failure_box.set_visibility(False)

            def on_endpoint_change(event: object) -> None:
                # Auto-fill the region by parsing the DSQL endpoint, so the user
                # does not have to repeat it. Leave the field untouched when the
                # endpoint has no recognizable region (Usability first).
                region = parse_region_from_endpoint(getattr(event, "value", "") or "")
                if region and region != (target_region.value or ""):
                    target_region.set_value(region)
                cluster_needed.set_visibility(not target_endpoint.value)
                invalidate_target()

            target_endpoint.on_value_change(on_endpoint_change)
            # Editing any other target field also invalidates a prior test.
            for _target_input in (target_region, target_username):
                _target_input.on_value_change(invalidate_target)

            async def on_test_target() -> None:
                state.target_failure = None
                update_next_state()
                target_status.classes(replace="text-sm")  # not the color of the last result
                try:
                    config = build_target_config(
                        cluster_endpoint=(target_endpoint.value or "").strip(),
                        region=(target_region.value or "").strip(),
                        # Aurora DSQL has a single database; build_target_config
                        # defaults it to "postgres" -- no user input needed.
                        username=(target_username.value or "").strip() or "admin",
                    )
                except (ValueError, TypeError):
                    target_status.set_text("")
                    state.set_target_verified(
                        False,
                        ConnectionResult(
                            success=False,
                            header="Check the target fields",
                            body="Enter each part in its own field: the host name of the "
                            "cluster as the Cluster endpoint, without https://, its AWS region, "
                            "and the database role as the Username.",
                        ),
                    )
                    update_next_state()
                    return

                state.set_target(config)

                target_status.set_text("Testing target connection...")
                # Pass the selected AWS profile so the IAM token is generated under
                # the same identity the rest of the workflow uses (see
                # check_target_connection); a profile-less test misleads.
                aws_profile = state.aws_profile
                result = await run.io_bound(target_tester, config, aws_profile)
                log_activity(
                    ActivityCategory.CONNECTION,
                    "test target connection",
                    status=(
                        ActivityStatus.SUCCESS
                        if result.success
                        else ActivityStatus.FAILURE
                    ),
                    target=config.cluster_endpoint,
                    detail=result.detail,
                )
                # As for the source: the verdict is about this config and this AWS profile.
                if state.target_config is not config or state.aws_profile != aws_profile:
                    ask_to_test_again("target", target_status)
                    return
                state.set_target_verified(
                    result.success, None if result.success else result
                )
                # Best-effort DSQL cluster "Name" tag for the diagram; only on
                # success and ignored on any error (falls back to cluster id).
                if result.success:
                    cluster_name = await run.io_bound(
                        cluster_name_fetcher, config, state.aws_profile
                    )
                    if state.target_config is not config or not state.target_verified:
                        ask_to_test_again("target", target_status)
                        return
                    state.set_target_cluster_name(cluster_name)
                if target_status.is_deleted:
                    return
                # A failure is explained in the box below (update_next_state).
                target_status.set_text(result.detail if result.success else "")
                target_status.classes(replace=f"text-sm {INLINE_HINT_TEXT['success']}")
                if result.success:
                    ui.notify(result.detail, type="positive")
                _reflect_conn_test(
                    target_ai_help,
                    side="target",
                    success=result.success,
                    coordinates=(
                        f"Aurora DSQL endpoint={config.cluster_endpoint} "
                        f"region={config.region} database={config.database} "
                        f"role={config.username}"
                    ),
                    detail=result.detail,
                )
                update_next_state()

            target_test_button = ui.button("Test target connection").props("outline")
            target_test_button.on_click(
                lambda: run_busy(target_test_button, on_test_target)
            )
            # Holder for the on-failure "Ask AI to help fix this" affordance.
            target_ai_help = ui.row().classes("w-full q-mt-xs")
            failure_boxes["target"] = (target_failure_box, target_ai_help)

        # --- AI-assisted conversion (optional, augmenting) -----------------
        with ui.card().classes("w-full"):
            # A configured named AWS profile is a strong signal the operator can
            # reach AWS (and likely Bedrock), so surface -- but never auto-enable
            # -- AI assist: expand the optional section by default. AI assist
            # stays opt-in / off by default (Requirement 11.1/11.2) because a
            # profile alone does not guarantee bedrock:InvokeModel access.
            ai_profile_configured = state.aws_profile is not None
            # Card header band (like the Source / Target / AWS-profile cards) so
            # this reads as one more step in the same console flow. The "Optional"
            # badge sets the expectation before the user reads a single word.
            ai_badge = _section_header(
                "auto_awesome", "AI Assist", ("Optional", "grey")
            )
            # The single sentence that says WHAT it is -- kept above the toggle so
            # the value proposition is read before the decision. AI Assist spans
            # the whole journey (per-object guidance in Evaluation, conversion
            # suggestions, and the AI chat), so the copy is no longer scoped to
            # "conversion" only. It offers nothing on Cut over beyond that chat: the
            # Cut over chat and its GO/HOLD verdict went in v0.1.479 (see
            # build_cutover_screen).
            ui.label(
                "Augment the deterministic workflow with an Amazon Bedrock–backed "
                "AI DBA across the whole migration — per-object guidance and "
                "conversion suggestions for objects marked Review needed or "
                "Unsupported, and query-lint and validation help — plus an always-available AI "
                "chat on every step."
            ).classes("text-sm text-gray-700")

            # The decision itself, front and centre: a single switch, not buried
            # under a wall of caveats. The caveats live in the grouped panel below.
            ai_enabled = ui.switch(
                "Enable AI Assist", value=state.ai_assist.enabled
            )

            # The section badge mirrors Connect's per-connection "Verified" badge: it
            # turns green only after a SUCCESSFUL "Verify AI access" for the current
            # settings. Any edit (toggle / model / region) invalidates that and reverts
            # it to the neutral "Optional" -- an unverified or changed config must never
            # read as green. In-session only (a preflight is a point-in-time check).
            # The verdict lives on the SESSION (state.ai_verified), not in a local
            # closure: it has to survive this page being rebuilt (navigating to a step
            # and back used to silently drop a green "Verified" badge) and it has to be
            # readable by the journey header and every step's AI affordance, which is
            # what stops the UI claiming AI works when Bedrock denies it.
            def refresh_ai_badge() -> None:
                if ai_badge is None:
                    return
                if not bool(ai_enabled.value):
                    label, color = "Optional", "grey"
                elif state.ai_verified is True:
                    label, color = "Verified", "positive"
                elif state.ai_verified is False:
                    # This is the screen the user recovers on, so it must SAY that
                    # Bedrock refused rather than reading as a neutral "Optional".
                    label, color = "Unavailable", "warning"
                else:
                    label, color = "Optional", "grey"
                ai_badge.set_text(label)
                ai_badge.props(f"color={color} outline")

            # Reflect the SESSION verdict on every (re)build. Without this the badge
            # keeps its constructor default, so returning to Connect (or resuming) drew
            # a grey "Optional" over an already-verified session -- and a denied session
            # showed nothing at all.
            refresh_ai_badge()
            # When a profile is configured but AI is still off, one info notice
            # nudges -- replacing the old free-floating "lightbulb" prose row.
            if ai_profile_configured and not state.ai_assist.enabled:
                _info_callout(
                    "Ready to use with your AWS profile",
                    f"AWS profile '{state.aws_profile}' is configured, so AI "
                    "Assist is available -- switch it on above when you want it.",
                )

            def _ai_note(icon: str, text: str, icon_class: str) -> None:
                _note(icon, text, icon_class)

            # The three caveats, grouped into ONE compact bordered panel so they
            # read as a single "good to know" reference block instead of three
            # loose gray rows competing with the controls around them.
            with ui.column().classes(
                "w-full gap-2 rounded-md border border-gray-200 bg-gray-50 p-3"
            ):
                _ai_note(
                    "verified_user",
                    "Opt-in and off by default -- the deterministic path always "
                    "runs first; AI never replaces it.",
                    "text-gray-500",
                )
                _ai_note(
                    "rate_review",
                    "Calls Amazon Bedrock (may add cost and latency); every "
                    "suggestion is review-only and applied only after you approve it.",
                    "text-amber-700",
                )
                _ai_note(
                    "key",
                    "Uses the AWS profile above (or your environment credential "
                    "chain) and needs the bedrock:InvokeModel permission.",
                    "text-gray-500",
                )

            # Bedrock settings, collapsed by default so the optional model/region
            # detail never pushes the primary Enable toggle or the Next action
            # down the page; expanded when AI is already enabled or a named AWS
            # profile is configured. Each field's guidance lives ON the field as a
            # Quasar ``hint`` (the same pattern as the Source/Target inputs above),
            # so the long gray paragraphs become part of the inputs they explain.
            with ui.expansion(
                "Bedrock settings",
                icon="tune",
                value=state.ai_assist.enabled or ai_profile_configured,
            ).classes("w-full").props("dense"):
                # Curated DROPDOWN (not free text): the supported global.anthropic.*
                # inference profiles, seeded from the deployment's BEDROCK_MODEL_ID. A
                # dropdown removes the "typo / wrong id -> MODEL_NOT_ENABLED" trap of a
                # free-text field; the IAM scope is provider-wide so any option is
                # invokable without a redeploy (subject to account model access). A
                # deployment-configured model OUTSIDE the curated set (e.g. a custom
                # BedrockModelArns override) is preserved as an extra option so it stays
                # selectable rather than being silently dropped from the picker.
                _model_options = list(SUPPORTED_BEDROCK_MODELS)
                if (
                    state.ai_assist.model_id
                    and state.ai_assist.model_id not in _model_options
                ):
                    _model_options.append(state.ai_assist.model_id)
                ai_model = ui.select(
                    _model_options,
                    label="Model ID (BEDROCK_MODEL_ID)",
                    value=state.ai_assist.model_id or DEFAULT_BEDROCK_MODEL_ID,
                ).props(
                    "hint=\"Bedrock model for AI Assist. It must be enabled once for "
                    "your AWS account (its agreement accepted).\""
                ).classes("w-full")
                ai_region = ui.input(
                    "Region (BEDROCK_REGION, optional)",
                    value=state.ai_assist.region or "",
                    placeholder="us-east-1",
                ).props(
                    "hint=\"Blank uses the region from your AWS profile; set it "
                    "when the model lives in a different region.\""
                ).classes("w-full")
                ui.link(
                    "Bedrock model IDs (AWS docs)",
                    "https://docs.aws.amazon.com/bedrock/latest/userguide/model-cards.html",
                    new_tab=True,
                ).classes("text-xs")

            # The AI status area: one short inline line for the transient / affirmative
            # states (verifying, a pass, a fallback or throttle note), and a Cloudscape
            # notice for a latched "unavailable" verdict -- a long, multi-step remedy that
            # does not block the migration, so it is amber like the badge above it, the
            # journey chip and the AI DBA panel's reply notice (never loose red text).
            ai_status = ui.column().classes("w-full gap-1")
            # The session verdict the badge + status area were last drawn for. It can
            # change while this view stays open without anything on it being clicked (the
            # header AI DBA, "What's next?", "Ask AI to help fix this", or a reply still
            # streaming from the previous screen latches a denial; a later success clears
            # it), so a light timer redraws both when -- and only when -- it changes.
            _ai_shown: dict[str, object] = {"verdict": None}

            def _ai_verdict() -> tuple[str, Optional[str]]:
                return (ai_availability(state), state.ai_unavailable_detail)

            def show_ai_status(text: str, tone: str, *, header: str = "") -> None:
                """Draw the status area + badge and record the verdict they show.

                With ``header`` the text is drawn as a notice box (``render_notice``);
                without, as one inline hint line -- or nothing at all for empty text.
                """
                ai_status.clear()
                with ai_status:
                    if header:
                        render_notice(ui, tone=tone, header=header, body=text)
                    elif text:
                        inline_hint(ui, text, tone=tone, classes="text-sm")
                refresh_ai_badge()
                _ai_shown["verdict"] = _ai_verdict()

            def refresh_ai_status() -> None:
                # From the SESSION alone only a latched denial has something to say: its
                # fixed, credential-free reason (Property 7), as an amber notice.
                # Otherwise the badge carries the state and the area is empty. OFF always
                # wins (ai_availability), so a reply that finished after AI was switched
                # off never paints a denial here.
                if ai_availability(state) == AI_UNAVAILABLE:
                    show_ai_status(
                        ai_unavailable_hint(state),
                        "warning",
                        header="AI Assist unavailable",
                    )
                else:
                    show_ai_status("", "neutral")

            def resync_ai_status() -> None:
                # Timer path: redraw only on a real change of the session verdict, so a
                # Verify's own message (a fallback-pass warning, a throttle note) is not
                # overwritten while the verdict it was drawn for still holds.
                if _ai_verdict() != _ai_shown["verdict"]:
                    refresh_ai_status()

            # Reflect the session verdict on every (re)build: a denial latched elsewhere
            # (e.g. by an AI DBA reply) used to show the amber "Unavailable" badge here
            # with an empty status line -- no reason, no next step.
            refresh_ai_status()
            # A child of this card, so it is deleted -- and stops -- with the card when the
            # view is rebuilt on navigation. Each tick only compares two in-memory fields.
            ui.timer(1.0, resync_ai_status)

            def persist_ai_settings(_event: object = None, *, save: bool = False) -> None:
                """Persist AI settings on every change (no explicit Save).

                Reads the current form values straight into the session so a
                user who toggles "Enable" (or edits the model/region) and
                proceeds never loses that intent. The form values are not
                written back here, so typing in the model/region fields is
                never disrupted.

                ``save`` additionally writes the durable snapshot. It is passed only for
                the DISCRETE controls (the switch and the model select): the region is
                free text whose change event fires per keystroke, and a snapshot write
                is a full serialize + store PUT, so saving per character would be a
                write storm. The region still reaches the snapshot on the next coarse
                event or navigation.
                """
                # set_ai_assist itself invalidates a prior successful verify whenever the
                # toggle / model / region MATERIALLY changes (mirrors Connect re-locking
                # a verified connection when it is edited), so the badge reverts to
                # "Optional" until the user re-verifies.
                state.set_ai_assist(
                    build_ai_assist_config(
                        enabled=bool(ai_enabled.value),
                        model_id=ai_model.value,
                        region=ai_region.value,
                    )
                )
                # FORCED redraw (not the timer's change test): any settings edit makes the
                # old status line stale, including a throttle / unknown / fallback note
                # drawn for a verdict that was already "unverified".
                refresh_ai_status()
                # Persist NOW. The snapshot signature already tracks the AI preference,
                # but nothing on this screen used to invoke the save hook, so turning the
                # switch OFF and reloading before navigating re-applied the stale AI-ON
                # snapshot and silently re-enabled AI.
                if save and on_state_change is not None:
                    on_state_change()

            def persist_ai_settings_and_save(_event: object = None) -> None:
                persist_ai_settings(_event, save=True)

            # Discrete controls save immediately (the toggle is the one whose loss caused
            # the stale AI-ON resurrect); the free-text region only updates the session.
            ai_enabled.on_value_change(persist_ai_settings_and_save)
            ai_model.on_value_change(persist_ai_settings_and_save)
            ai_region.on_value_change(persist_ai_settings)

            async def on_verify_ai_access() -> None:
                # Verify against what is currently in the form (already
                # persisted on change). Uses the same global profile/session
                # as every other AWS client (Requirement 9.5).
                config = build_ai_assist_config(
                    enabled=bool(ai_enabled.value),
                    model_id=ai_model.value,
                    region=ai_region.value,
                )
                state.set_ai_assist(config)
                ai_model.set_value(config.model_id)

                show_ai_status("Verifying AI access...", "neutral")
                # The credentials the check runs with, captured beside ``config`` so the
                # result can be matched to both once it arrives (see below) -- by value,
                # with the same key the AI panel matches a reply's outcome to (G20).
                profile = state.aws_profile
                sent_with = ai_settings_key(state)
                # verify_access is non-blocking (never raises); run it off the
                # event loop like the connection tests.
                result = await run.io_bound(verify_runner, config, profile)
                # Pass the configured model so a pass that landed on a fallback is
                # shown as a warning, not as a clean green success.
                display = map_access_check_display(
                    result, configured_model_id=config.model_id
                )
                # Skip UI updates if the page was rebuilt while awaiting
                # (NiceGUI #3028): the element/slot may have been deleted.
                if ai_status.is_deleted:
                    return
                # Only the Verify button is disabled while the check runs: the model,
                # region and AWS profile inputs and the switch stay live (so does a second
                # tab on the same session), and each change already reset the verdict.
                # This result is then about settings that are no longer selected --
                # recording it would paint "Verified" (or latch a denial) on a config that
                # was never checked -- so it is dropped: no toast, no fallback adoption, no
                # verdict. A change that was undone (A -> B -> A) compares equal and keeps
                # the result.
                if ai_settings_key(state) != sent_with:
                    if ai_availability(state) == AI_UNVERIFIED:
                        show_ai_status(
                            "AI settings changed during the check. Click Verify AI "
                            "access to check the current settings.",
                            "neutral",
                        )
                    else:
                        refresh_ai_status()  # switched off (or a denial latched since)
                    return
                # Carry the verdict severity into the persistent status line (not
                # only the transient toast): route the notify type through the
                # design-system inline-hint palette instead of leaving it as bare
                # gray text with no severity cue.
                tone = {
                    "positive": "success",
                    "negative": "error",
                    "warning": "warning",
                }.get(display.notify_type, "neutral")
                ui.notify(display.message, type=display.notify_type)
                # Adopt the model that actually ANSWERED. Without this, a preflight that
                # passed on a fallback left the denied/not-enabled model configured, so
                # every real call still failed -- the fallback proved a working model
                # existed and then nothing used it. The status line and toast already name
                # both ids, and the dropdown visibly moves, so the substitution is not
                # silent; set_ai_assist resets verification, so nothing claims green.
                answered = getattr(result, "model_id", None)
                if getattr(result, "ok", False) and answered and answered != config.model_id:
                    config = build_ai_assist_config(
                        enabled=bool(ai_enabled.value),
                        model_id=answered,
                        region=ai_region.value,
                    )
                    state.set_ai_assist(config)
                    ai_model.set_value(config.model_id)
                    if on_state_change is not None:
                        on_state_change()
                # Turn the section badge green only on a CLEAN pass (a fallback pass is
                # reported as a warning, not success, so it must not read as Verified).
                # Record the verdict on the SESSION so the journey header and every
                # step's AI affordance agree with what the preflight just found. An
                # authorization failure (AI_LATCHING_REASONS) latches "unavailable" (the
                # affordances go disabled-with-a-reason); a throttle / unknown failure
                # only leaves it unverified, since those are transient and AI may still
                # work.
                if display.notify_type == "positive":
                    state.set_ai_verified(True)
                elif getattr(result, "reason", None) in AI_LATCHING_REASONS:
                    # These are hard negatives for THIS config: every call would fail the
                    # same way, so the affordances go disabled-with-a-reason. (display
                    # .message is the fixed, credential-free, actionable copy.)
                    state.set_ai_verified(False, display.message)
                else:
                    state.set_ai_verified(None)
                # Drawn LAST -- after the fallback adoption above (whose set_value fires
                # persist_ai_settings and its forced redraw) and after the latch -- and
                # recorded, so the resync timer leaves this verdict's message alone. A
                # latch is drawn as the "unavailable" notice (its detail IS this message),
                # exactly as a later rebuild of this view draws it.
                if ai_availability(state) == AI_UNAVAILABLE:
                    refresh_ai_status()
                else:
                    show_ai_status(display.message, tone)

            # Verify button + the "auto-saved" reassurance on one row, so the
            # action and its caption sit together at the foot of the card.
            with ui.row().classes("items-center gap-3 no-wrap"):
                ai_verify_button = ui.button("Verify AI access").props("outline")
                inline_hint(
                    ui, "Settings are saved automatically.", tone="neutral"
                )
            # Whether a Verify AI access check is running: the switch can flip while it
            # does, and the button must then stay disabled until the check ends and
            # follow the switch after it (G20) -- run_busy's restore alone re-enabled it
            # with AI Assist switched off.
            verify_running = {"on": False}

            async def on_verify_click() -> None:
                verify_running["on"] = True
                try:
                    await run_busy(
                        ai_verify_button,
                        on_verify_ai_access,
                        enabled_after=lambda: bool(ai_enabled.value),
                    )
                finally:
                    verify_running["on"] = False

            ai_verify_button.on_click(on_verify_click)

            # AI Assist is the single gate: with it OFF the app never calls Bedrock,
            # so the model/region settings and the access preflight are meaningless.
            # Lock those inputs and the Verify button until the switch is enabled, and
            # keep them in sync as it flips -- the Bedrock section reads as contingent
            # on the toggle instead of offering an action for a disabled feature.
            def sync_ai_controls(_event: object = None) -> None:
                on = bool(ai_enabled.value)
                ai_model.set_enabled(on)
                ai_region.set_enabled(on)
                ai_verify_button.set_enabled(on and not verify_running["on"])

            sync_ai_controls()
            ai_enabled.on_value_change(sync_ai_controls)

        # --- Continue to the migration workflow ---------------------------
        # Next is locked until BOTH connections have been verified by a
        # successful test; a failed test or an edit to a verified connection
        # re-locks it (Usability first: visible gate with clear guidance).
        ui.separator()
        next_hint = ui.label().classes("text-sm text-gray-500")

        def on_next_click() -> None:
            # Defensive: only navigate when truly ready, even if the button was
            # somehow clicked while disabled.
            if on_next is not None and state.connection_ready():
                on_next()

        with ui.row().classes("w-full justify-end"):
            next_button = ui.button(
                next_label(),
                on_click=on_next_click,
            )
        update_next_state()
        if running_load is not None:
            from dsql_migrator.ui.data_migration._live_loads import render_running_load

            # Below the button: it can appear while the page is open and must not move it.
            render_running_load(ui, running_load)


__all__ = [
    "build_source_config",
    "build_target_config",
    "parse_region_from_endpoint",
    "make_source_engine_factory",
    "check_source_connection",
    "check_target_connection",
    "discover_aws_profiles",
    "profile_selector_options",
    "normalize_profile_selection",
    "connection_status_badge",
    "ENV_CREDENTIAL_CHAIN_LABEL",
    "build_connect_page",
]
