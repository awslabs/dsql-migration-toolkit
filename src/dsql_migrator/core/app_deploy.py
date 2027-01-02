# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Deploy, read and delete the tool's own app stack (``deploy`` / ``status`` / ``destroy``).
Opening a deployed app (``open``) is :mod:`~dsql_migrator.core.app_open`.

The CloudFormation templates in ``deploy/`` stay the source of truth: this module only finds
the values their parameters need, checks what can be checked before anything is created, and
applies the template as a change set the operator sees first.

- Nothing is guessed silently. A value that cannot be told apart from another candidate is
  asked for (:class:`Operator`), or stops the run with the candidates and the option to name.
- Unlike :mod:`~dsql_migrator.core.rds_metadata`, whose lookups are optional decoration and
  answer ``None`` for any failure, a lookup here decides what is deployed, so a denied, a
  missing and an ambiguous answer are each their own message.
- It prints nothing: every line goes through :class:`Operator`, and AWS is reached only
  through the injected session, so tests run it with fakes.
"""

from __future__ import annotations

import hashlib
import ipaddress
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from itertools import combinations, product
from pathlib import Path
from typing import Any, NamedTuple, Optional, Protocol

from dsql_migrator.core.app_jobs import RunningJob, running_job
from dsql_migrator.core.cdc import CDC_STACK_NAME_LEGACY_PREFIX, CDC_STACK_NAME_PREFIX
from dsql_migrator.core.ec2_metadata import (
    NO_EGRESS,
    PRIVATE,
    PUBLIC,
    VIA_FIREWALL,
    VIA_NAT_GATEWAY,
    classify_route_table,
)
from dsql_migrator.core.rds_metadata import (
    is_cluster_endpoint,
    parse_db_identifier,
    parse_rds_region,
)
from dsql_migrator.core.s3_ownership import OwnedBucket, refusal_text
from dsql_migrator.core.s3_provision import (
    S3ProvisionError,
    earlier_plugin_bucket_name,
    ensure_plugin_bucket,
    get_account_id,
    managed_bucket_remedy,
    regional_plugin_bucket_name,
)

PROGRAM = "dsql-migration-toolkit"
# How to start it: from a checkout, where uv does not put the program on the PATH.
LAUNCH = f"uv run {PROGRAM}"
FARGATE = "fargate"
EC2 = "ec2"
# How the app of a Fargate stack is opened: the template's parameter AppAccess. The single EC2
# host has no such parameter; it is always opened through Session Manager.
SESSION_MANAGER = "session-manager"
LOAD_BALANCER = "load-balancer"
_CDC_PREFIXES = (CDC_STACK_NAME_PREFIX, CDC_STACK_NAME_LEGACY_PREFIX)


# --- Errors ----------------------------------------------------------------------------------


class DeployError(RuntimeError):
    """The command cannot go on. ``exit_code`` is the process exit code, ``code`` the AWS
    error code when AWS answered one."""

    exit_code = 1

    def __init__(self, message: str, *, code: str = "") -> None:
        super().__init__(message)
        self.code = code


class UsageError(DeployError):
    """The command line (or config file) has to change before this can run."""

    exit_code = 2


class CredentialsError(DeployError):
    """The AWS credentials are missing or no longer valid."""


class Declined(DeployError):
    """The operator said no."""


# --- What the engine needs from its caller ---------------------------------------------------


class Operator(Protocol):
    """The person (or script) running the command."""

    #: Whether a question can be asked. False without a terminal, and with ``--yes``.
    interactive: bool

    def say(self, text: str) -> None: ...

    def confirm(self, question: str) -> bool: ...

    def choose(self, question: str, options: Sequence[str]) -> int: ...

    def type_name(self, question: str) -> str: ...


@dataclass(frozen=True)
class DeployRequest:
    """The merged options of one ``deploy`` (command line over config file).

    ``origins`` says where each option came from, for the printed values.
    """

    target: str = FARGATE
    stack_name: Optional[str] = None
    region: Optional[str] = None
    profile: Optional[str] = None
    dsql: Optional[str] = None
    source: Optional[str] = None
    vpc_id: Optional[str] = None
    source_cidr: Optional[str] = None
    source_port: Optional[int] = None
    certificate: Optional[str] = None
    self_signed: bool = False
    public: Optional[bool] = None  # False was said; None was not
    admin_email: Optional[str] = None
    domain: Optional[str] = None
    allow_cidr: Optional[str] = None
    ai: Optional[bool] = None
    subnets: tuple[str, ...] = ()
    alb_subnets: tuple[str, ...] = ()
    access: Optional[str] = None
    set: Mapping[str, str] = field(default_factory=dict)
    tags: Mapping[str, str] = field(default_factory=dict)
    yes: bool = False
    dry_run: bool = False
    origins: Mapping[str, str] = field(default_factory=dict)

    def origin(self, option: str) -> str:
        return self.origins.get(option, f"--{option}")


_SET_ALIASES = {
    "DsqlClusterArn": "dsql",
    "VpcId": "vpc-id",
    "SourceDbCidr": "source-cidr",
    "SourceDbPort": "source-port",
    "CertificateArn": "certificate",
    "CognitoAdminEmail": "admin-email",
    "AppDomainName": "domain",
    "AllowedIngressCidr": "allow-cidr",
    "AppAccess": "access",
}

#: The options that only a load balancer has, and the template's parameters that do. The
#: parameters with an option of their own are here for what does not come through the CLI.
LOAD_BALANCER_OPTIONS = (
    "certificate", "self-signed", "public", "admin-email", "domain", "allow-cidr", "alb-subnets",
)
LOAD_BALANCER_PARAMETERS = (
    "AlbScheme", "AlbSubnetIds", "AllowedIngressCidr", "AppDomainName", "CertificateArn",
    "CognitoAdminEmail", "CognitoDomainPrefix", "EnableCognitoAuth",
)


def load_balancer_options(given: Mapping[str, Any], parameters: Mapping[str, str]) -> list[str]:
    """What only a load balancer has among ``given`` options (by option name) and ``parameters``
    (``--set``, as ``set.<name>``). A flag that says no asks for none; an empty text is a value
    that was given."""
    return [
        *(o for o in LOAD_BALANCER_OPTIONS if given.get(o) or given.get(o) == ""),
        *(f"set.{p}" for p in LOAD_BALANCER_PARAMETERS if p in parameters
          and not (p == "EnableCognitoAuth" and parameters[p] != "true")),
    ]


def set_aliases(target: str) -> dict[str, str]:
    """The template parameters that have an option of their own: ``--set`` of one means that
    option, so it gets the same checks."""
    if target == EC2:
        return {**_SET_ALIASES, "HostSubnetId": "subnets"}
    return {**_SET_ALIASES, "ServiceSubnetIds": "subnets", "AlbSubnetIds": "alb-subnets"}


@dataclass(frozen=True)
class DeployResult:
    """How a ``deploy`` ended (every other ending raises :class:`DeployError`)."""

    created: bool = False
    #: The resolved, non-secret inputs of a first deploy, by option name.
    inputs: Mapping[str, Any] = field(default_factory=dict)
    #: The new app runs, and the ``open`` command forwards a port to it.
    can_open: bool = False


# --- The two app stacks ----------------------------------------------------------------------


@dataclass(frozen=True)
class AppStack:
    target: str
    template: str
    default_name: str
    label: str
    #: Parameters only this template has: what identifies a deployed stack as this one. The
    #: name proves nothing, and the description changed between versions.
    marks: frozenset[str]
    max_name: int


APP_STACKS = {
    FARGATE: AppStack(
        FARGATE, "cloudformation.yaml", "dsql-migration-toolkit", "ECS Fargate app stack",
        frozenset({"DsqlClusterArn", "AlbSubnetIds", "ServiceSubnetIds", "CertificateArn"}),
        28,  # <stack>-alb: a load balancer name has at most 32 characters
    ),
    EC2: AppStack(
        EC2, "cloudformation-ec2.yaml", "dsql-migration-toolkit-ec2",
        "single EC2 host app stack",
        frozenset({"DsqlClusterArn", "HostSubnetId", "StateVolumeSizeGiB"}),
        53,  # <stack>-cdc-deploy: an IAM role name has at most 64 characters
    ),
}

# Replacing or removing one of these loses state or changes the address people use.
_PROTECTED_TYPES = {
    "AWS::Cognito::UserPool": "the sign-in users",
    "AWS::ElasticLoadBalancingV2::LoadBalancer": "the app's address",
    "AWS::EC2::Instance": "the host",
    "AWS::EC2::Volume": "the state volume",
}

# The load balancer and target group have fixed names, so CloudFormation cannot create a
# replacement next to the old one: an update that changes one of these fails and rolls back.
_FIXED_WITH_A_BALANCER = ("AlbScheme", "VpcId", "AppPort")

# ECS documentation, "Fargate task CPU and memory": the MiB each CPU size takes (Linux).
_GB = 1024
_FARGATE_MEMORY: dict[str, tuple[Sequence[int], str]] = {
    "256": ((512, _GB, 2 * _GB), "512, 1024 or 2048"),
    "512": (range(_GB, 4 * _GB + 1, _GB), "1024 to 4096 in steps of 1024"),
    "1024": (range(2 * _GB, 8 * _GB + 1, _GB), "2048 to 8192 in steps of 1024"),
    "2048": (range(4 * _GB, 16 * _GB + 1, _GB), "4096 to 16384 in steps of 1024"),
    "4096": (range(8 * _GB, 30 * _GB + 1, _GB), "8192 to 30720 in steps of 1024"),
    "8192": (range(16 * _GB, 60 * _GB + 1, 4 * _GB), "16384 to 61440 in steps of 4096"),
    "16384": (range(32 * _GB, 120 * _GB + 1, 8 * _GB), "32768 to 122880 in steps of 8192"),
    "32768": ((60 * _GB, 120 * _GB, 244 * _GB), "61440, 122880 or 249856"),
}

# ECS documentation, "Supported Regions for Amazon ECS on AWS Fargate": the regions where
# Linux tasks run in some zones only, by zone ID (a zone's letter differs per account).
_FARGATE_ZONES = {
    "us-west-1": {"usw1-az1", "usw1-az3"},
    "ap-northeast-1": {"apne1-az1", "apne1-az2", "apne1-az4"},
    "cn-north-1": {"cnn1-az1", "cnn1-az2"},
}

_SELF_SIGNED_TAG = "mysql-dsql-migrator-test-selfsigned"
_SELF_SIGNED_CN = "mysql-dsql-migrator.test"
_OPENSSL_CONFIG = f"""\
[req]
distinguished_name = dn
x509_extensions = v3
prompt = no
[dn]
CN = {_SELF_SIGNED_CN}
[v3]
subjectAltName = DNS:{_SELF_SIGNED_CN}
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
"""

_POLL_SECONDS = 5.0
_READ_FAILURES_TOLERATED = 5
_CHANGE_SET_POLLS = 120
_QUIET_POLLS = 120  # 10 minutes without an event: longer than a normal start of the app's task
_TASK_POLLS = 3  # every 15 seconds while the service starts: has a task of it stopped?


# --- AWS access ------------------------------------------------------------------------------

DENIED = frozenset(
    {"AccessDenied", "AccessDeniedException", "UnauthorizedOperation", "UnauthorizedException"}
)
_CREDENTIAL_CODES = frozenset(
    {
        "ExpiredToken", "ExpiredTokenException", "RequestExpired", "InvalidClientTokenId",
        "UnrecognizedClientException", "AuthFailure", "InvalidToken",
    }
)
# botocore's own errors when it cannot find or refresh credentials, by class name.
_CREDENTIAL_ERRORS = frozenset(
    {
        "NoCredentialsError", "PartialCredentialsError", "CredentialRetrievalError",
        "SSOTokenLoadError", "UnauthorizedSSOTokenError", "TokenRetrievalError",
        "RefreshWithMFAUnsupportedError",  # a role with MFA, at its second renewal
        "LoginRefreshRequired", "LoginTokenLoadError",  # `aws login`
    }
)


def _error_code(exc: BaseException) -> str:
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        return str((response.get("Error") or {}).get("Code") or "")
    return ""


def _first_line(exc: BaseException) -> str:
    return (str(exc).splitlines() or [type(exc).__name__])[0]


class Aws:
    """One region's clients from one session, whose failures say what was being done."""

    def __init__(self, session: Any, region: str) -> None:
        self._session = session
        self.region = region
        self._clients: dict[str, Any] = {}

    def client(self, service: str) -> Any:
        if service not in self._clients:
            self._clients[service] = self._session.client(service, region_name=self.region)
        return self._clients[service]

    def call(
        self, service: str, operation: str, doing: str, *, hint: str = "", **kwargs: Any
    ) -> Any:
        """``client.operation(**kwargs)``; a failure becomes a :class:`DeployError` that
        says what the tool was doing (``doing``) and, for a denial, ``hint``."""
        try:
            client = self.client(service)
            return getattr(client, operation)(**kwargs)
        except Exception as exc:  # noqa: BLE001 - every failure is classified here
            code = _error_code(exc)
            if code in _CREDENTIAL_CODES or type(exc).__name__ in _CREDENTIAL_ERRORS:
                raise CredentialsError(
                    f"The AWS credentials are missing or expired (while trying to {doing}: "
                    f"{_first_line(exc)}). Sign in again, then run the command again.",
                    code=code,
                ) from exc
            if code in DENIED:
                action = _iam_action(client, service, operation)
                raise DeployError(
                    f"This AWS identity may not {doing} ({action} was denied: "
                    f"{_first_line(exc)}). Allow {action}{', or ' + hint if hint else ''}.",
                    code=code,
                ) from exc
            raise DeployError(f"Could not {doing}: {_first_line(exc)}", code=code) from exc

    def pages(
        self, service: str, operation: str, doing: str, key: str, *,
        marker: str = "NextToken", **kwargs: Any,
    ) -> Iterator[dict]:
        """Every item under ``key`` of a paged operation; ``marker`` is its name for the token."""
        token: Optional[str] = None
        while True:
            page = self.call(
                service, operation, doing, **kwargs, **({marker: token} if token else {})
            )
            yield from page.get(key) or []
            token = page.get(marker)
            if not token:
                return


def _iam_action(client: Any, service: str, operation: str) -> str:
    mapping = getattr(getattr(client, "meta", None), "method_to_api_mapping", None)
    name = mapping.get(operation) if isinstance(mapping, dict) else None
    return f"{service}:{name or ''.join(part.title() for part in operation.split('_'))}"


def command(verb: str, stack: str, region: str, profile: Optional[str] = None) -> str:
    """A command line of this tool, to paste as it is."""
    tail = f" --profile {profile}" if profile else ""
    return f"{LAUNCH} {verb} --stack-name {stack} --region {region}{tail}"


#: What forwards a port through Session Manager. AWS gives it out on its own, apart from the CLI.
PLUGIN = "session-manager-plugin"


def how_to_install_plugin(platform: str = sys.platform) -> str:
    if platform == "darwin":
        return f"Install it with: brew install --cask {PLUGIN}"
    return (
        "How to install it: https://docs.aws.amazon.com/systems-manager/latest/userguide/"
        "session-manager-working-with-install-plugin.html"
    )


# --- The template ----------------------------------------------------------------------------


@dataclass(frozen=True)
class Template:
    path: Path
    body: str
    parameters: Mapping[str, Mapping[str, Any]]

    def default(self, name: str) -> str:
        return _text(self.parameters.get(name, {}).get("Default", ""))

    def check(self, name: str, value: str, origin: str) -> None:
        """``value`` against what the template says about parameter ``name``."""
        spec = self.parameters.get(name)
        if spec is None:
            raise UsageError(
                f"{origin}: {self.path.name} has no parameter {name}. It has: "
                f"{', '.join(sorted(self.parameters))}."
            )
        problem = ""
        allowed = [_text(item) for item in spec.get("AllowedValues") or []]
        pattern = spec.get("AllowedPattern")
        if allowed and value not in allowed:
            problem = f"must be one of {', '.join(allowed)}"
        elif pattern and not re.search(pattern, value):
            problem = str(spec.get("ConstraintDescription") or f"must match {pattern}")
        elif spec.get("Type") == "Number":
            try:
                number = float(value)
            except ValueError:
                problem = "must be a number"
            else:
                low, high = spec.get("MinValue"), spec.get("MaxValue")
                if low is not None and number < float(low):
                    problem = f"must be at least {low}"
                elif high is not None and number > float(high):
                    problem = f"must be at most {high}"
        if problem:
            raise UsageError(f"{origin}: {name}={value!r} {problem}.")


def _text(value: Any) -> str:
    return str(value).lower() if isinstance(value, bool) else str(value)


def load_template(stack: AppStack, directory: Optional[Path] = None) -> Template:
    import yaml  # local: only these commands parse a template

    path = (directory or Path(__file__).resolve().parents[3] / "deploy") / stack.template
    try:
        body = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise DeployError(
            f"The CloudFormation template {path} cannot be read ({exc.strerror or exc}). Run "
            f"this command from a checkout of the repository (git clone, then {LAUNCH} ...)."
        ) from exc
    return Template(path, body, yaml.safe_load(body)["Parameters"])


# --- Parsing what the operator typed ---------------------------------------------------------

_DSQL_ARN = re.compile(r"arn:aws[a-zA-Z-]*:dsql:([a-z0-9-]+):(\d{12}):cluster/([a-z0-9]+)")
_DSQL_HOST = re.compile(r"([a-z0-9]+)\.dsql(?:-[a-z0-9]+)?\.([a-z0-9-]+)\.on\.aws")
_CERTIFICATE_ARN = re.compile(r"arn:aws[a-zA-Z-]*:acm:([a-z0-9-]+):\d{12}:certificate/.+")
_RDS_IDENTIFIER = re.compile(r"[a-zA-Z][a-zA-Z0-9-]*")
_EMAIL = re.compile(r"[^@\s]+@[^@\s]+\.[^@\s]+")
_DOMAIN = re.compile(r"(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z0-9-]{2,}")
_STACK_NAME = re.compile(r"[a-zA-Z][-a-zA-Z0-9]{0,127}")


class DsqlRef(NamedTuple):
    cluster_id: str
    region: Optional[str]
    account: Optional[str]


def parse_dsql(value: str) -> DsqlRef:
    """A DSQL cluster named by its ARN, endpoint or bare identifier."""
    text = value.strip()
    if match := _DSQL_ARN.fullmatch(text):
        return DsqlRef(match[3], match[1], match[2])
    host = _host(text)
    if match := _DSQL_HOST.fullmatch(host):
        return DsqlRef(match[1], match[2], None)
    if re.fullmatch(r"[a-z0-9]+", text):
        return DsqlRef(text, None, None)
    raise UsageError(
        f"--dsql {value!r} is not an Aurora DSQL cluster ARN "
        "(arn:aws:dsql:<region>:<account>:cluster/<id>), endpoint "
        "(<id>.dsql.<region>.on.aws) or identifier."
    )


def _host(value: str) -> str:
    """The host of an endpoint pasted with a scheme, a port or a trailing dot."""
    return value.strip().split("://")[-1].split("/")[0].split(":")[0].rstrip(".").lower()


def _source_region(source: Optional[str]) -> Optional[str]:
    return parse_rds_region(_host(source)) if source and "." in source else None


def parse_ingress_cidr(value: str, option: str) -> str:
    """``value`` as a canonical IPv4 CIDR (so 0.0.0.0/0 has one spelling)."""
    try:
        network = ipaddress.ip_network(value.strip(), strict=True)
        if network.version == 4:
            return str(network)
        problem = "is IPv6, which the template's rule does not take"
    except ValueError as exc:
        problem = f"is not an IPv4 range such as 10.0.0.0/16 or 203.0.113.5/32 ({exc})"
    raise UsageError(f"{option} {value!r} {problem}.")


def check_stack_name(name: str, stack: AppStack, *, new: bool) -> None:
    """Whether ``name`` can be this tool's app stack. The length and case rules bind only a
    new stack: an existing one already deployed under its name."""
    if not _STACK_NAME.fullmatch(name):
        raise UsageError(
            f"--stack-name {name!r} is not a CloudFormation stack name: letters, digits and "
            "hyphens, starting with a letter."
        )
    if name.lower().startswith(_CDC_PREFIXES):
        raise UsageError(
            f"--stack-name {name}: names that start with {' or '.join(_CDC_PREFIXES)} belong "
            "to the CDC stacks the app itself creates and deletes. Use another name, such as "
            f"{stack.default_name}."
        )
    if not new:
        return
    if len(name) > stack.max_name:
        raise UsageError(
            f"--stack-name {name} has {len(name)} characters; this stack takes at most "
            f"{stack.max_name}, because its resources are named after it."
        )
    if stack.target == FARGATE and name != name.lower():
        raise UsageError(
            f"--stack-name {name}: use lower case ({name.lower()}). The load balancer is named "
            "after the stack, and Cognito sign-in needs its DNS name in lower case."
        )
    if stack.target == FARGATE and name.startswith("internal-"):
        raise UsageError(
            f"--stack-name {name}: the load balancer is named after the stack, and a load "
            "balancer name cannot start with internal-."
        )


def _check_balancer_name(job: _Deploy) -> None:
    """Whether a deployed stack that had none can get a load balancer: it is named after the
    stack. One made without this command may have any name."""
    name, longest, previous = job.name, job.stack.max_name, job.previous or {}
    signs_in = job.request.public or job.request.set.get(
        "EnableCognitoAuth", previous.get("EnableCognitoAuth")
    ) == "true"
    if len(name) > longest:
        why = f"{len(name)} characters are too many"
    elif name.lower().startswith("internal-"):
        why = "a load balancer name cannot start with internal-"
    elif signs_in and name != name.lower():
        why = "the Cognito sign-in needs it in lower case"
    else:
        return
    raise UsageError(
        f"The stack {name} cannot get a load balancer, which is named after the stack: {why}. "
        "The name of a stack cannot be changed, so deploy a new one under another --stack-name: "
        f"at most {longest} characters, in lower case."
    )


def resolve_region(request: DeployRequest, session: Any) -> str:
    """The region to work in: the DSQL cluster's, else ``--region``, else the session's."""
    dsql = parse_dsql(request.dsql).region if request.dsql else None
    source = _source_region(request.source)
    if dsql and source and dsql != source:
        raise UsageError(
            f"The Aurora DSQL cluster is in {dsql} and the source is in {source}. The app runs "
            "in one region with both, so use a cluster in the source's region."
        )
    named = dsql or source
    if named and request.region and request.region != named:
        raise UsageError(
            f"{request.origin('region')} is {request.region}, but the "
            f"{'Aurora DSQL cluster' if dsql else 'source'} is in {named}. Leave --region out, "
            f"or give {named}."
        )
    return session_region(named or request.region, session)


def session_region(region: Optional[str], session: Any) -> str:
    # As the AWS CLI does. boto3 reads AWS_DEFAULT_REGION only, so without this an exported
    # AWS_REGION (which the deployment guide sets) was ignored and the stack "not found".
    found = region or os.environ.get("AWS_REGION") or getattr(session, "region_name", None)
    if not found:
        raise UsageError(
            "No AWS region: give --region, set AWS_REGION, or set a default region for the "
            "profile."
        )
    return str(found)


# --- Discovery -------------------------------------------------------------------------------


def _pick_one(ask: Operator, question: str, options: Sequence[str], remedy: str) -> int:
    """The index of the operator's choice; without one to ask, a stop that lists them."""
    if ask.interactive:
        return ask.choose(question, options)
    listed = "\n".join(f"  {i}. {option}" for i, option in enumerate(options, 1))
    raise UsageError(f"{question} There is more than one candidate:\n{listed}\n{remedy}")


# An IDLE or INACTIVE cluster is ready: a connection wakes it.
_DSQL_NOT_READY = frozenset(
    {"CREATING", "PENDING_SETUP", "DELETING", "PENDING_DELETE", "DELETED", "FAILED"}
)


def find_dsql_cluster(aws: Aws, ref: DsqlRef, account: str) -> str:
    """The cluster's ARN, once it is known to exist in this account and region."""
    if ref.account and ref.account != account:
        raise DeployError(
            f"The Aurora DSQL cluster belongs to account {ref.account}, but these credentials "
            f"are for {account}. Use credentials for {ref.account} (--profile)."
        )
    try:
        info = aws.call(
            "dsql", "get_cluster", f"read the Aurora DSQL cluster {ref.cluster_id}",
            identifier=ref.cluster_id,
        )
    except DeployError as exc:
        if exc.code == "ResourceNotFoundException":
            raise DeployError(
                f"No Aurora DSQL cluster {ref.cluster_id} in {aws.region} for this account. "
                "Check --dsql and, for a bare identifier, --region.", code=exc.code,
            ) from exc
        raise
    status = str(info.get("status") or "")
    if status in _DSQL_NOT_READY:
        raise DeployError(
            f"The Aurora DSQL cluster {ref.cluster_id} is {status}. Deploy once it is ACTIVE."
        )
    return str(info["arn"])


class Candidate(NamedTuple):
    """A cluster or database of the region that an option could name."""

    value: str  # what the option takes
    text: str  # how it is shown
    problem: str = ""  # why it cannot be used


def _bullets(candidates: Sequence[Candidate]) -> str:
    return "\n".join(
        f"  - {c.text}{f': it {c.problem}' if c.problem else ''}" for c in candidates
    )


_DESCRIBED_CLUSTERS = 20  # each one's name and state is a request of its own


def list_dsql_clusters(aws: Aws) -> list[Candidate]:
    """The region's Aurora DSQL clusters; a short list with each one's name and state."""
    ids = sorted(  # AWS lists them in another order each time, and the operator picks a number
        str(row["identifier"])
        for row in aws.pages(
            "dsql", "list_clusters", "list the Aurora DSQL clusters", "clusters",
            marker="nextToken",
        )
    )
    found = []
    for cluster_id in ids:
        info: Mapping[str, Any] = {}
        if len(ids) <= _DESCRIBED_CLUSTERS:
            try:
                info = aws.call(
                    "dsql", "get_cluster", f"read the Aurora DSQL cluster {cluster_id}",
                    identifier=cluster_id,
                )
            except DeployError:
                pass  # shown by its identifier; the one that is chosen is read again
        status, problem = str(info.get("status") or ""), ""
        if status in _DSQL_NOT_READY:
            status, problem = "", f"is {status}"
        known = ", ".join(filter(None, [(info.get("tags") or {}).get("Name"), status]))
        found.append(
            Candidate(cluster_id, f"{cluster_id} ({known})" if known else cluster_id, problem)
        )
    return found


@dataclass(frozen=True)
class SourceFacts:
    label: str
    vpc_id: str
    port: int
    security_groups: tuple[str, ...]
    #: What the app's Connect page starts with: "mysql" or "postgres", and the writer's host.
    engine: str
    host: str


_NOT_IN_RDS = (
    "for a source that is not in RDS (or cannot be read), describe it with --vpc-id, "
    "--source-cidr and --source-port instead of --source"
)
_ENGINES = ("mysql", "aurora-mysql", "postgres", "aurora-postgresql")


def find_source(aws: Aws, source: str, ask: Operator) -> SourceFacts:
    """The source database's VPC, port and security groups, from its identifier or endpoint."""
    host = _host(source) if "." in source else ""
    kinds = ("instance", "cluster")
    identifier = source.strip()
    if host:
        if not parse_rds_region(host):
            raise UsageError(f"--source {source!r} is not an RDS endpoint: {_NOT_IN_RDS}.")
        second = host.split(".")[1]
        if second.startswith(("cluster-custom-", "proxy-")):
            raise UsageError(
                f"--source {source!r} is a custom or proxy endpoint. Give the database "
                "cluster's or instance's own identifier."
            )
        identifier = str(parse_db_identifier(host))
        kinds = ("cluster",) if is_cluster_endpoint(host) else ("instance",)
    if not _RDS_IDENTIFIER.fullmatch(identifier):
        raise UsageError(
            f"--source {source!r} is not an RDS/Aurora instance or cluster identifier, or its "
            f"endpoint; {_NOT_IN_RDS}."
        )
    found = [row for kind in kinds if (row := _describe_db(aws, kind, identifier))]
    if not found:
        what = " or ".join(f"DB {kind}" for kind in kinds)
        raise DeployError(
            f"No RDS {what} {identifier} in {aws.region} for this account. It has to be in the "
            f"Aurora DSQL cluster's region. Check --source; {_NOT_IN_RDS}.{_sources_there(aws)}"
        )
    if len(found) == 2 and found[0][1].get("DBClusterIdentifier") == identifier:
        found = found[1:]  # the instance is that cluster's own member: the same database
    index = 0
    if len(found) == 2:
        index = _pick_one(
            ask, f"Which {identifier} is the source?",
            [f"DB {kind} {identifier} ({row.get('Engine')})" for kind, row in found],
            "Give the endpoint of the one you mean as --source.",
        )
    kind, row = found[index]
    engine = str(row.get("Engine") or "")
    if engine not in _ENGINES:
        raise DeployError(
            f"DB {kind} {identifier} runs {engine or 'an unknown engine'}; the tool migrates "
            "RDS and Aurora MySQL and PostgreSQL."
        )
    if _has_no_vpc(row):
        raise DeployError(
            f"DB {kind} {identifier} is in no VPC: it is reached over the internet only, so the "
            "app cannot run next to it. The tool needs a source in a VPC: move the cluster into "
            "one (modify it to use VPC networking; clients outside that VPC then lose their "
            "connection), or restore a snapshot of it into one and give that copy as --source."
        )
    groups = tuple(
        str(g["VpcSecurityGroupId"])
        for g in row.get("VpcSecurityGroups") or []
        if g.get("VpcSecurityGroupId") and g.get("Status", "active") == "active"
    )
    endpoint = row.get("Endpoint")  # an instance's; a cluster's is a plain host name
    port = row.get("Port") or (endpoint.get("Port") if isinstance(endpoint, dict) else None)
    subnet_group = row.get("DBSubnetGroup")
    if isinstance(subnet_group, str):  # a cluster names its subnet group only
        answer = aws.call(
            "rds", "describe_db_subnet_groups", f"read the DB subnet group {subnet_group}",
            hint=_NOT_IN_RDS, DBSubnetGroupName=subnet_group,
        )
        subnet_group = (answer.get("DBSubnetGroups") or [{}])[0]
    vpc_id = (subnet_group or {}).get("VpcId")
    if not (vpc_id and groups and port):
        raise DeployError(
            f"RDS does not say yet which VPC, security group and port DB {kind} {identifier} "
            f"uses (is it still being created?). Wait until it is available; {_NOT_IN_RDS}."
        )
    return SourceFacts(
        f"{kind} {identifier} ({engine})", str(vpc_id), int(port), groups,
        "postgres" if "postgres" in engine else "mysql", _writer_host(aws, row),
    )


def _writer_host(aws: Aws, row: Mapping[str, Any]) -> str:
    """The writer endpoint of the database in ``row``, because CDC cannot use a reader. An
    instance of a cluster may be a reader, so its cluster is asked; its own endpoint is used
    when that cannot be read."""
    endpoint = row.get("Endpoint")
    if not isinstance(endpoint, dict):  # a cluster's is the writer's
        return str(endpoint or "")
    if row.get("DBClusterIdentifier"):
        try:
            cluster = _describe_db(aws, "cluster", str(row["DBClusterIdentifier"]))
        except DeployError:
            cluster = None
        if cluster and cluster[1].get("Endpoint"):
            return str(cluster[1]["Endpoint"])
    return str(endpoint.get("Address") or "")


def _has_no_vpc(row: Mapping[str, Any]) -> bool:
    """Is this database outside every VPC, as an Aurora cluster made with express configuration
    is? One that is still being created, or moved into a VPC, can say so too: that one is
    waited for."""
    status = row.get("Status") or row.get("DBInstanceStatus")
    return status not in ("creating", "modifying") and (
        row.get("InternetAccessGatewayEnabled") is True or not row.get("DBSubnetGroup")
    )


def _describe_db(aws: Aws, kind: str, identifier: str) -> Optional[tuple[str, dict]]:
    operation, parameter, key, missing = {
        "instance": (
            "describe_db_instances", "DBInstanceIdentifier", "DBInstances",
            ("DBInstanceNotFound", "DBInstanceNotFoundFault"),
        ),
        "cluster": (
            "describe_db_clusters", "DBClusterIdentifier", "DBClusters",
            ("DBClusterNotFoundFault", "DBClusterNotFound"),
        ),
    }[kind]
    try:
        rows = aws.call(
            "rds", operation, f"look up the source DB {kind} {identifier}", hint=_NOT_IN_RDS,
            **{parameter: identifier},
        ).get(key)
    except DeployError as exc:
        if exc.code in missing:
            return None
        raise
    return (kind, rows[0]) if rows else None


def list_sources(aws: Aws) -> list[Candidate]:
    """The databases of the region the tool can migrate: the clusters, and the instances that
    belong to none. RDS also lists Neptune and DocumentDB ones, which are left out."""
    rows = [
        (kind, row)
        for kind, operation, key in (
            ("cluster", "describe_db_clusters", "DBClusters"),
            ("instance", "describe_db_instances", "DBInstances"),
        )
        for row in aws.pages("rds", operation, f"list the DB {kind}s", key, marker="Marker")
        if row.get("Engine") in _ENGINES
        and not (kind == "instance" and row.get("DBClusterIdentifier"))
    ]
    vpcs: dict[str, str] = {}  # by subnet group: all that a cluster's row names
    if any(kind == "cluster" for kind, _ in rows):
        try:
            vpcs = {
                str(group["DBSubnetGroupName"]): str(group.get("VpcId") or "")
                for group in aws.pages(
                    "rds", "describe_db_subnet_groups", "list the DB subnet groups",
                    "DBSubnetGroups", marker="Marker",
                )
            }
        except DeployError:
            pass  # the clusters are shown without their VPC
    names = [str(row[f"DB{kind.title()}Identifier"]) for kind, row in rows]
    found = []
    for name, (kind, row) in zip(names, rows):
        group, endpoint = row.get("DBSubnetGroup"), row.get("Endpoint")
        vpc = group.get("VpcId") if isinstance(group, dict) else vpcs.get(str(group))
        address = endpoint.get("Address") if isinstance(endpoint, dict) else endpoint
        status = str(row.get("Status") or row.get("DBInstanceStatus") or "")
        known = [row["Engine"], vpc, status if status != "available" else ""]
        found.append(
            Candidate(
                # An unrelated cluster and instance can share a name; an endpoint is one's own.
                str(address) if address and names.count(name) > 1 else name,
                f"DB {kind} {name} ({', '.join(filter(None, known))})",
                "is in no VPC" if _has_no_vpc(row) else "",
            )
        )
    return found


def _sources_there(aws: Aws) -> str:
    """For a source that was not found: the ones there are, when they can be listed."""
    try:
        found = list_sources(aws)
    except DeployError:
        return ""
    if not found:
        return f"\n{aws.region} has no MySQL or PostgreSQL database in RDS."
    return f"\nThe source databases in {aws.region}:\n{_bullets(found)}"


def find_vpc(aws: Aws, vpc_id: str, account: str) -> list[str]:
    """The VPC's IPv4 ranges, primary first, once it is known to be this account's own."""
    try:
        vpcs = aws.call(
            "ec2", "describe_vpcs", f"read the VPC {vpc_id}", VpcIds=[vpc_id]
        ).get("Vpcs")
    except DeployError as exc:
        if exc.code.startswith("InvalidVpcID"):
            vpcs = None
        else:
            raise
    if not vpcs:
        raise DeployError(f"No VPC {vpc_id} in {aws.region} for this account.")
    vpc = vpcs[0]
    if str(vpc.get("OwnerId") or account) != account:
        raise DeployError(
            f"VPC {vpc_id} is shared from account {vpc['OwnerId']}. The app has to run in a VPC "
            "this account owns: the roles that later create the CDC infrastructure cannot use "
            "a shared one."
        )
    ranges = [str(vpc["CidrBlock"])]
    for item in vpc.get("CidrBlockAssociationSet") or []:
        cidr = str(item.get("CidrBlock"))
        state = (item.get("CidrBlockState") or {}).get("State", "associated")
        if cidr not in ranges and state == "associated":
            ranges.append(cidr)
    return ranges


_MIN_FREE_IPS = 8  # what an Application Load Balancer asks of each of its subnets


@dataclass(frozen=True)
class Subnet:
    subnet_id: str
    az: str
    kind: str  # PUBLIC, PRIVATE (with egress) or NO_EGRESS
    via: str
    network_acl: str = ""
    free_ips: int = 0
    name: str = ""
    assigns_public_ip: bool = False
    zone_id: str = ""
    #: Why the app cannot run in its zone; the load balancer still can.
    unfit: str = ""

    def __str__(self) -> str:
        name = f" {self.name}" if self.name else ""
        way = f"{self.kind}, via {self.via}" if self.via else "no 0.0.0.0/0 route"
        unfit = f", {self.unfit}" if self.unfit else ""
        full = f", only {self.free_ips} free addresses" if self.free_ips < _MIN_FREE_IPS else ""
        return f"{self.subnet_id}{name} ({self.az}, {way}{full}{unfit})"


def read_subnets(aws: Aws, vpc_id: str) -> list[Subnet]:
    """The VPC's usable subnets, each classified by the route table that serves it: the one
    it is associated with, else the VPC's main one."""
    where = [{"Name": "vpc-id", "Values": [vpc_id]}]
    explicit: dict[str, tuple[str, str]] = {}
    main = (NO_EGRESS, "")
    for table in aws.pages(
        "ec2", "describe_route_tables", "read the VPC's route tables", "RouteTables",
        Filters=where,
    ):
        kind = classify_route_table(table.get("Routes") or [])
        for association in table.get("Associations") or []:
            if association.get("Main"):
                main = kind
            if association.get("SubnetId"):
                explicit[association["SubnetId"]] = kind
    acls = {
        association["SubnetId"]: str(acl["NetworkAclId"])
        for acl in aws.pages(
            "ec2", "describe_network_acls", "read the VPC's network ACLs", "NetworkAcls",
            Filters=where,
        )
        for association in acl.get("Associations") or []
        if association.get("SubnetId")
    }
    subnets = []
    for row in aws.pages(
        "ec2", "describe_subnets", "read the VPC's subnets", "Subnets", Filters=where
    ):
        subnet_id, az = str(row["SubnetId"]), str(row["AvailabilityZone"])
        # A Local Zone, Wavelength Zone, Outpost or IPv6-only subnet takes neither the load
        # balancer nor the task.
        if (
            not re.fullmatch(re.escape(aws.region) + "[a-z]", az)
            or row.get("OutpostArn")
            or row.get("Ipv6Native")
            or row.get("State", "available") != "available"
        ):
            continue
        kind, via = explicit.get(subnet_id, main)
        names = [t.get("Value") for t in row.get("Tags") or [] if t.get("Key") == "Name"]
        subnets.append(
            Subnet(
                subnet_id, az, kind, via, acls.get(subnet_id, ""),
                int(row.get("AvailableIpAddressCount", 0)), str(names[0] if names else ""),
                bool(row.get("MapPublicIpOnLaunch")), str(row.get("AvailabilityZoneId") or ""),
            )
        )
    return sorted(subnets, key=lambda s: (s.az, s.subnet_id))


#: The subnets one Availability Zone is used through: the app's, and, when the load balancer
#: needs others, the load balancer's.
Place = tuple[Subnet, ...]


def _place_text(place: Place) -> str:
    roles = ("task in ", "load balancer in ") if len(place) == 2 and place[0] != place[1] else ("",)
    return ", ".join(
        f"{role}{subnet}, network ACL {subnet.network_acl}" for role, subnet in zip(roles, place)
    )


def pick_places(
    places: Sequence[Place], count: int, ask: Operator, notes: list[str], *,
    purpose: str, option: str, one_will_do: bool = False,
) -> list[Place]:
    """One place in each of ``count`` zones, or ``[]`` when the candidates have not that many.
    With ``one_will_do``, a single place where no equivalent ones are in ``count`` zones.

    Subnets that leave through the same kind of gateway and share a network ACL do the same
    job, so any of them is right. Candidates that differ in either are the operator's choice,
    unless there is only one way to have enough zones; that is used, and noted.
    """
    groups: dict[tuple, dict[str, Place]] = {}
    for place in sorted(places, key=lambda p: [(-s.free_ips, s.subnet_id) for s in p]):
        if all(s.free_ips >= _MIN_FREE_IPS for s in place):
            kind = tuple((s.via, s.network_acl) for s in place)
            groups.setdefault(kind, {}).setdefault(place[0].az, place)
    options = [
        [zones[az] for az in sorted(zones)[:count]]
        for _, zones in sorted(groups.items())
        if len(zones) >= count
    ]
    if not options and one_will_do and count > 1:
        return pick_places(places, 1, ask, notes, purpose=purpose, option=option)
    if not options:
        by_zone: dict[str, list[Place]] = {}
        for _, zones in sorted(groups.items()):
            for az, place in zones.items():
                by_zone.setdefault(az, []).append(place)
        options = [
            list(chosen)
            for zone_set in combinations(sorted(by_zone), count)
            for chosen in product(*(by_zone[az] for az in zone_set))
        ]
        differ = "differ in how they reach the internet or in their network ACL"
        if len(options) == 1:
            notes.append(
                f"The only subnets that fit {purpose} {differ}: "
                f"{'; '.join(map(_place_text, options[0]))}. To use others, name them with "
                f"{option}."
            )
        elif options and not ask.interactive:
            listed = "\n".join(f"  - {_place_text(place)}" for place in places)
            raise UsageError(
                f"No {count} equivalent subnets for {purpose}: the candidates {differ}.\n"
                f"{listed}\nName the ones to use with {option}."
            )
    if len(options) < 2:
        return options[0] if options else []
    index = _pick_one(
        ask, f"Which subnets for {purpose}?",
        ["; ".join(map(_place_text, chosen)) for chosen in options],
        f"Name the ones to use with {option}.",
    )
    return options[index]


def _accept_public(ask: Operator, private: Sequence[Subnet], what: str, why: str) -> None:
    """The operator's yes to a public IP address, where private subnets exist but do not fit."""
    listed = "\n".join(f"  - {s}" for s in private)
    reason = f"There are private subnets with an outbound route, but {why}:\n{listed}"
    remedy = "Free up addresses in them, or name the subnets to use with --subnets."
    if not ask.interactive:
        raise UsageError(
            f"{reason}\nThe only others that fit are public, which would give {what} a public IP "
            f"address. {remedy}"
        )
    ask.say(reason)
    if not ask.confirm(f"Run {what} in a public subnet, with a public IP address, instead?"):
        raise Declined(f"Nothing was deployed. {remedy}")


def _refuse_unfit(subnets: Sequence[Subnet]) -> None:
    unfit = [s for s in subnets if s.unfit]
    if unfit:
        raise UsageError(
            f"--subnets: the app cannot run in {', '.join(str(s) for s in unfit)}. Name a subnet "
            "in another Availability Zone."
        )


def _named_subnets(
    subnets: Sequence[Subnet], ids: Sequence[str], option: str, vpc_id: str
) -> list[Subnet]:
    known = {s.subnet_id: s for s in subnets}
    missing = [i for i in ids if i not in known]
    if missing:
        listed = "\n".join(f"  - {s}" for s in subnets)
        raise UsageError(
            f"{option}: {', '.join(missing)} is not a usable subnet of {vpc_id}. Its usable "
            f"subnets are:\n{listed}"
        )
    return [known[i] for i in ids]


def _or_no_load_balancer(subnets: Sequence[Subnet]) -> str:
    """For a load balancer without two zones: that the app needs one subnet without it, when one
    of ``subnets`` would do."""
    if not any(s.kind != NO_EGRESS and s.free_ips >= _MIN_FREE_IPS for s in subnets):
        return ""
    return (
        f" Or deploy without a load balancer (--access {SESSION_MANAGER}, and none of its "
        "options): that needs only one subnet and no certificate."
    )


@dataclass(frozen=True)
class Network:
    service: list[Subnet]
    alb: list[Subnet]
    public_ip: bool
    notes: tuple[str, ...] = ()


def _zones(subnets: Sequence[Subnet]) -> list[str]:
    return sorted({s.az for s in subnets})


def choose_fargate_network(
    subnets: Sequence[Subnet],
    ask: Operator,
    *,
    vpc_id: str,
    internet_facing: bool,
    service_ids: Sequence[str] = (),
    alb_ids: Sequence[str] = (),
    custom_image: bool = False,
) -> Network:
    """The task's and the load balancer's subnets, given or found, checked to work together."""
    notes: list[str] = []
    service = _named_subnets(subnets, service_ids, "--subnets", vpc_id)
    alb = _named_subnets(subnets, alb_ids, "--alb-subnets", vpc_id)
    public = [s for s in subnets if s.kind == PUBLIC]
    _refuse_unfit(service)
    if not service:
        # The load balancer sends traffic only to zones it has a subnet in. An internet-facing
        # one needs a public subnet there, so the two are picked together, zone by zone.
        both = internet_facing and not alb
        served = _zones(alb) if alb else _zones(subnets)
        usable = [s for s in subnets if s.az in served and not s.unfit]
        for kind in (PRIVATE, PUBLIC):
            tasks = [s for s in usable if s.kind == kind]
            places: list[Place] = [(s,) for s in tasks]
            if both and kind == PUBLIC:
                places = [(s, s) for s in tasks]
            elif both:
                places = [(s, p) for s in tasks for p in public if p.az == s.az]
            chosen = pick_places(
                places, 2, ask, notes,
                purpose="the Fargate task" + (" and the load balancer" if both else ""),
                option="--subnets" + (" and --alb-subnets" if both else ""),
            )
            if chosen:
                break
        else:
            listed = "\n".join(f"  - {s}" for s in subnets) or "  (none)"
            raise DeployError(
                "The app needs subnets with an outbound route to the internet (its image and "
                f"the AWS APIs) in two Availability Zones, and {vpc_id} has none that fit"
                f"{' next to a public subnet in the same zones' if internet_facing else ''}:\n"
                f"{listed}\nAdd a NAT gateway route, or name subnets with --subnets."
                f"{'' if internet_facing else _or_no_load_balancer(subnets)}"
            )
        service = [place[0] for place in chosen]
        if both:
            alb = [place[1] for place in chosen]
        if service[0].kind == PUBLIC:
            private = [s for s in subnets if s.kind == PRIVATE]
            why = "No private subnets with an outbound route in two zones, so the task"
            if len(_zones(private)) >= 2:
                _accept_public(
                    ask, private, "the task",
                    f"not in two zones with {_MIN_FREE_IPS} free addresses where the task can run "
                    "and the load balancer has a subnet",
                )
                why = "The task"
            notes.append(
                f"{why} runs in public subnets with a public IP address (AssignPublicIp). Its "
                "security group still takes traffic only from the load balancer."
            )
    if not alb:
        if not internet_facing:
            alb = service
        else:
            zones = _zones(service)
            alb = [
                place[0]
                for place in pick_places(
                    [(s,) for s in public if s.az in zones], len(zones), ask, notes,
                    purpose="the internet-facing load balancer", option="--alb-subnets",
                )
            ]
            if not alb:
                listed = "\n".join(f"  - {s}" for s in public) or "  (none)"
                raise DeployError(
                    "An internet-facing load balancer needs a public subnet (a 0.0.0.0/0 route "
                    f"to an internet gateway) with {_MIN_FREE_IPS} free addresses in each of "
                    f"{', '.join(zones)}, the zones the task runs in. The public subnets of "
                    f"{vpc_id} are:\n{listed}\nName the subnets with --subnets and "
                    "--alb-subnets."
                )
    for option, group in (("--subnets", service), ("--alb-subnets", alb)):
        if len(_zones(group)) < 2:
            task_only = option == "--subnets" and not internet_facing
            raise UsageError(
                f"{option}: {', '.join(s.subnet_id for s in group)} are all in {group[0].az}. "
                "Name subnets in two different Availability Zones."
                f"{_or_no_load_balancer(group) if task_only else ''}"
            )
    if len(_zones(alb)) != len(alb):
        raise UsageError("--alb-subnets: a load balancer takes one subnet per Availability Zone.")
    stray = [s for s in service if s.az not in _zones(alb)]
    if stray:
        raise UsageError(
            f"The task could start in {', '.join(str(s) for s in stray)}, where the load "
            "balancer has no subnet, and then never gets traffic. Use the same zones for "
            "--subnets and --alb-subnets."
        )
    if internet_facing:
        closed = [s for s in alb if s.kind != PUBLIC and s.via != VIA_FIREWALL]
        if closed:
            raise UsageError(
                f"--alb-subnets: {', '.join(str(s) for s in closed)} has no route to an "
                "internet gateway, so an internet-facing load balancer there cannot be reached."
            )
    notes += _without_egress(service, custom_image)
    return Network(service, alb, any(s.kind == PUBLIC for s in service), tuple(notes))


def _without_egress(
    service: Sequence[Subnet], custom_image: bool, also: str = ""
) -> list[str]:
    """Refuse task subnets without a way out, or, where VPC endpoints may replace it, the note on
    which ones the task needs (``also``: one more)."""
    cut_off = [s for s in service if s.kind == NO_EGRESS]
    if not cut_off:
        return []
    listed = ", ".join(str(s) for s in cut_off)
    if not custom_image:
        raise UsageError(
            f"--subnets: {listed} cannot reach the public image registry or the AWS APIs. "
            "Use subnets with a NAT gateway route, or, with VPC endpoints for every AWS "
            "API the app uses, name your own copy of the image with "
            "--set ContainerImageUri=<private ECR URI>."
        )
    return [
        f"{listed}: the task starts only if VPC endpoints cover ECR, S3, CloudWatch Logs, "
        f"Secrets Manager, STS{also} and Aurora DSQL. A source password in Secrets Manager needs "
        "one for RDS too. This is not checked."
    ]


def choose_task_network(
    subnets: Sequence[Subnet], ask: Operator, *, vpc_id: str, ids: Sequence[str] = (),
    custom_image: bool = False,
) -> Network:
    """The task's subnets without a load balancer, given or found. One is enough; a second one
    just like it in another zone is used too, so that ECS can start the task there."""
    notes: list[str] = []
    service = _named_subnets(subnets, ids, "--subnets", vpc_id)
    _refuse_unfit(service)
    if not service:
        private = [s for s in subnets if s.kind == PRIVATE]
        for group in (private, [s for s in subnets if s.kind == PUBLIC]):
            chosen = pick_places(
                [(s,) for s in group if not s.unfit], 2, ask, notes,
                purpose="the Fargate task", option="--subnets", one_will_do=True,
            )
            if chosen:
                break
        else:
            listed = "\n".join(f"  - {s}" for s in subnets) or "  (none)"
            raise DeployError(
                "The app needs a subnet with an outbound route to the internet (its image and the "
                f"AWS APIs), and {vpc_id} has none that fits:\n{listed}\nAdd a NAT gateway route, "
                "or name subnets with --subnets."
            )
        service = [place[0] for place in chosen]
        if service[0].kind == PUBLIC:
            why = "No private subnet with an outbound route, so the task"
            if private:
                _accept_public(
                    ask, private, "the task",
                    f"none with {_MIN_FREE_IPS} free addresses where the task can run",
                )
                why = "The task"
            notes.append(
                f"{why} runs in a public subnet with a public IP address (AssignPublicIp). Its "
                "security group takes no inbound traffic."
            )
    notes += _without_egress(service, custom_image, ", Session Manager (ssmmessages)")
    # The template asks for load balancer subnets in any case, and then uses none.
    return Network(service, service, any(s.kind == PUBLIC for s in service), tuple(notes))


_OWN_IP = (
    "The host gets a public IP address (AssignPublicIp), its only way out to the internet from "
    "that subnet. Its security group takes no inbound traffic."
)


def choose_host_subnet(
    subnets: Sequence[Subnet], ask: Operator, *, vpc_id: str, ids: Sequence[str] = (),
    own_ip: bool = False,
) -> Network:
    """The single EC2 host's subnet, given or found. ``own_ip``: the host can ask for a public
    IP address itself (AssignPublicIp) where the subnet assigns none."""
    if ids:
        if len(ids) != 1:
            raise UsageError("--subnets: the single EC2 host takes one subnet.")
        host = _named_subnets(subnets, ids, "--subnets", vpc_id)
        bare = host[0].kind == PUBLIC and not host[0].assigns_public_ip
        if host[0].kind == NO_EGRESS or (bare and not own_ip):
            why = ""
            if bare:
                why = " (the subnet assigns no public IP address, and AssignPublicIp is DISABLED)"
            raise UsageError(
                f"--subnets: a host in {host[0]} has no way out to the internet{why}, which its "
                "first boot needs to install the app. Use a subnet with a NAT gateway route."
            )
        _refuse_unfit(host)
        return Network(host, [], bare, (_OWN_IP,) if bare else ())
    notes: list[str] = []
    private = [s for s in subnets if s.kind == PRIVATE]
    public = [s for s in subnets if s.kind == PUBLIC and s.assigns_public_ip]
    others = [s for s in subnets if s.kind == PUBLIC and not s.assigns_public_ip and own_ip]
    for group in (private, public, others):
        chosen = pick_places(
            [(s,) for s in group if not s.unfit], 1, ask, notes,
            purpose="the EC2 host", option="--subnets",
        )
        if chosen:
            break
    else:
        listed = "\n".join(f"  - {s}" for s in subnets) or "  (none)"
        raise DeployError(
            f"The host needs a subnet with an outbound route to the internet, and {vpc_id} has "
            f"none that fits:\n{listed}\nAdd a NAT gateway route, or name one with --subnets."
        )
    host = [chosen[0][0]]
    if host[0].kind == PUBLIC:
        why = "No private subnet with an outbound route, so the host"
        if private:
            _accept_public(
                ask, private, "the host",
                f"none with {_MIN_FREE_IPS} free addresses where the host can run",
            )
            why = "The host"
        notes.append(
            f"{why} runs in a public subnet. {_OWN_IP}" if host[0] in others else
            f"{why} runs in a public subnet that gives it a public IP address. Its security "
            "group takes no inbound traffic."
        )
    return Network(host, [], host[0] in others, tuple(notes))


def _mark_unfit(job: _Deploy, subnets: Sequence[Subnet], instance_type: str) -> list[Subnet]:
    """``subnets`` with the ones in a zone where the app cannot run marked so."""
    if job.fargate:
        zones = _FARGATE_ZONES.get(job.aws.region)
        return [
            replace(s, unfit=f"where Fargate does not run ({s.zone_id})")
            if zones and s.zone_id and s.zone_id not in zones else s
            for s in subnets
        ]
    try:
        offered = {
            row["Location"]
            for row in job.aws.pages(
                "ec2", "describe_instance_type_offerings",
                f"read which zones offer {instance_type}", "InstanceTypeOfferings",
                LocationType="availability-zone",
                Filters=[{"Name": "instance-type", "Values": [instance_type]}],
            )
        }
    except DeployError as exc:
        if exc.code not in DENIED:
            raise
        job.notes.append(f"Whether the host's zone offers {instance_type} is not checked: {exc}")
        return list(subnets)
    return [
        s if s.az in offered else replace(s, unfit=f"where {instance_type} is not offered")
        for s in subnets
    ]


# --- The certificate -------------------------------------------------------------------------


def check_certificate(aws: Aws, arn: str, *, internet_facing: bool, domain: str) -> list[str]:
    """Refuse a certificate the load balancer cannot use; the notes to print otherwise."""
    match = _CERTIFICATE_ARN.fullmatch(arn)
    if not match:
        raise UsageError(f"--certificate {arn!r} is not an ACM certificate ARN.")
    if match[1] != aws.region:
        raise UsageError(
            f"--certificate is in {match[1]}; the load balancer needs one in {aws.region}. "
            f"Request or import it in {aws.region}."
        )
    try:
        cert = aws.call(
            "acm", "describe_certificate", "read the certificate", CertificateArn=arn
        )["Certificate"]
    except DeployError as exc:
        if exc.code == "ResourceNotFoundException":
            raise DeployError(f"No ACM certificate {arn} for this account.", code=exc.code) from exc
        raise
    status = str(cert.get("Status") or "")
    if status != "ISSUED":
        step = "Name another with --certificate."
        if status == "PENDING_VALIDATION":
            step = "Finish its validation in ACM, or name another with --certificate."
        elif status == "EXPIRED":
            step = "Renew it in ACM, or name another with --certificate."
        if status != "PENDING_VALIDATION" and not internet_facing:
            step += " For a new self-signed TEST certificate instead, give --self-signed."
        raise DeployError(
            f"The certificate {arn} is {status or 'not issued'}; the load balancer needs one "
            f"that is ISSUED. {step}"
        )
    if internet_facing and _is_self_signed(cert):
        raise UsageError(
            "--certificate names a self-signed certificate, which a public deployment does not "
            "use. Request one from ACM for a domain you own."
        )
    names = [str(n).lower() for n in cert.get("SubjectAlternativeNames") or []]
    if _is_self_signed(cert):
        return ["The certificate is self-signed: browsers warn before they open the app."]
    if names and not domain:
        return [
            f"The certificate covers {', '.join(names)}, but the app's address will be the load "
            "balancer's own name, so browsers will warn. To avoid that, give --domain <a name the "
            "certificate covers> and point that name at the load balancer in your DNS."
        ]
    if domain and names and not any(_covers(name, domain) for name in names):
        return [
            f"The certificate covers {', '.join(names)}, not {domain} (--domain): browsers will "
            "warn."
        ]
    return []


def _is_self_signed(cert: Mapping[str, Any]) -> bool:
    if cert.get("Type") != "IMPORTED":
        return False

    def common_name(value: Any) -> str:
        found = re.search(r"CN\s*=\s*([^,]+)", str(value or ""))
        return (found[1] if found else str(value or "")).strip().lower()

    subject = common_name(cert.get("Subject"))
    return bool(subject) and subject == common_name(cert.get("Issuer"))


def _covers(name: str, domain: str) -> bool:
    if name.startswith("*."):
        return domain.partition(".")[2] == name[2:]
    return name == domain


def find_self_signed(aws: Aws, now: datetime, *, prefer: str = "") -> Optional[str]:
    """An unexpired self-signed TEST certificate this tool (or ``deploy/create_test_cert.sh``)
    imported: ``prefer`` when it is one, else the one that lasts longest."""
    found: list[tuple[bool, datetime, str]] = []
    for row in aws.pages(
        "acm", "list_certificates", "list the certificates", "CertificateSummaryList",
        CertificateStatuses=["ISSUED"],
    ):
        expires, arn = row.get("NotAfter"), str(row["CertificateArn"])
        if row.get("Type", "IMPORTED") != "IMPORTED" or not expires or expires <= now:
            continue
        tags = aws.call(
            "acm", "list_tags_for_certificate", "read a certificate's tags", CertificateArn=arn
        ).get("Tags") or []
        if {"Key": "Name", "Value": _SELF_SIGNED_TAG} in tags:
            found.append((arn == prefer, expires, arn))
    return max(found)[2] if found else None


def import_self_signed(aws: Aws, run: Callable[..., Any] = subprocess.run) -> str:
    """Create a self-signed TEST certificate (the same as ``deploy/create_test_cert.sh``) and
    import it into ACM. The private key exists only in a 0600 file in a private directory,
    removed whatever happens, and is never printed."""
    directory = Path(tempfile.mkdtemp(prefix="dsql-toolkit-cert-"))
    try:
        config, key, cert = (directory / n for n in ("openssl.cnf", "key.pem", "cert.pem"))
        config.write_text(_OPENSSL_CONFIG, encoding="utf-8")
        os.close(os.open(key, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
        try:
            run(
                ["openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "365",
                 "-keyout", str(key), "-out", str(cert), "-config", str(config)],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        except FileNotFoundError as exc:
            raise DeployError(
                "Creating a self-signed certificate needs the openssl command, which is not "
                "installed. Install it, or give a certificate with --certificate."
            ) from exc
        except subprocess.CalledProcessError as exc:
            raise DeployError(
                f"openssl could not create the certificate (exit code {exc.returncode}). Give "
                "a certificate with --certificate."
            ) from exc
        return str(
            aws.call(
                "acm", "import_certificate", "import the self-signed certificate into ACM",
                hint="give a certificate with --certificate",
                Certificate=cert.read_bytes(), PrivateKey=key.read_bytes(),
                Tags=[{"Key": "Name", "Value": _SELF_SIGNED_TAG}],
            )["CertificateArn"]
        )
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def cognito_domain_prefix(account: str, region: str, stack: str) -> str:
    """A sign-in domain prefix that is the same for every run of one stack. Prefixes are
    unique in a region across all accounts and may not contain "aws", "amazon" or "cognito",
    which a stack name might: a digest settles both, and shows no account ID."""
    digest = hashlib.sha256(f"{account}/{region}/{stack}".encode()).hexdigest()
    return f"dsql-toolkit-{digest[:16]}"


# --- Reading a stack -------------------------------------------------------------------------


def describe_stack(aws: Aws, name: str) -> Optional[dict]:
    """The stack, or ``None`` when there is none by that name."""
    try:
        return aws.call(
            "cloudformation", "describe_stacks", f"read the stack {name}", StackName=name
        )["Stacks"][0]
    except DeployError as exc:
        if exc.code == "ValidationError" and "does not exist" in str(exc):
            return None
        raise


def _pairs(rows: Any, name: str) -> dict[str, str]:
    return {str(r[f"{name}Key"]): str(r.get(f"{name}Value", "")) for r in rows or []}


def stack_parameters(stack: Mapping[str, Any]) -> dict[str, str]:
    return _pairs(stack.get("Parameters"), "Parameter")


def stack_outputs(stack: Mapping[str, Any]) -> dict[str, str]:
    return _pairs(stack.get("Outputs"), "Output")


def identify(stack: Mapping[str, Any]) -> Optional[AppStack]:
    """Which of the tool's app stacks this is, by the parameters it was deployed with."""
    names = set(stack_parameters(stack))
    return next((s for s in APP_STACKS.values() if s.marks <= names), None)


def access_of(app: AppStack, parameters: Mapping[str, str]) -> str:
    """How the app of a deployed stack is opened. A Fargate stack from before the parameter
    existed has a load balancer."""
    return SESSION_MANAGER if app.target == EC2 else parameters.get("AppAccess", LOAD_BALANCER)


def _not_ours(name: str) -> DeployError:
    return DeployError(
        f"The stack {name} is not an app stack of this tool, so it was left alone. Check "
        "--stack-name."
    )


def _app_stacks(aws: Aws) -> list[dict]:
    """This tool's app stacks in the region; none when this identity may not list them."""
    try:
        return [
            stack
            for stack in aws.pages(
                "cloudformation", "describe_stacks", "read the region's stacks", "Stacks"
            )
            if identify(stack)
        ]
    except DeployError:
        return []


def _named(
    stacks: Sequence[Mapping[str, Any]], verb: str, region: str, profile: Optional[str]
) -> str:
    """Each app stack on a line with its state and the command line for it."""
    lines = []
    for stack in stacks:
        app = identify(stack)
        line = command(verb, str(stack["StackName"]), region, profile)
        if verb == "deploy" and app is APP_STACKS[EC2]:
            line += f" --target {EC2}"
        label = app.label if app else ""
        lines.append(f"  - {stack['StackName']} ({label}, {stack.get('StackStatus')}): {line}")
    return "\n".join(lines)


def find_app(
    aws: Aws, stack_name: Optional[str], verb: str, ask: Operator, profile: Optional[str]
) -> tuple[str, dict]:
    """The stack a command that only reads means, with its name: the one that was named, else the
    one of the default name, else the region's only app stack."""
    name = stack_name or APP_STACKS[FARGATE].default_name
    stack = describe_stack(aws, name)
    if stack is None:
        found = _app_stacks(aws)
        if stack_name or len(found) != 1:
            raise _no_stack(name, aws.region, found, verb, profile)
        stack = found[0]
        ask.say(f"No stack {name} in {aws.region}. This is the tool's only app stack there:")
        name = str(stack["StackName"])
    if identify(stack) is None and stack.get("StackStatus") != "REVIEW_IN_PROGRESS":
        raise _not_ours(name)
    return name, stack


def _no_stack(
    name: str, region: str, found: Sequence[Mapping[str, Any]], verb: str, profile: Optional[str]
) -> DeployError:
    if found:
        return DeployError(
            f"No stack {name} in {region}. This tool's app stacks there:\n"
            f"{_named(found, verb, region, profile)}"
        )
    return DeployError(
        f"No stack {name} in {region}. Check --stack-name, --region and --profile. On a single "
        f"EC2 host the default name is {APP_STACKS[EC2].default_name}. An app stack from an "
        "earlier version of the deployment guide is named mysql-dsql-migrator "
        "(mysql-dsql-migrator-ec2 on a single EC2 host)."
    )


_UPDATABLE = frozenset(
    {"CREATE_COMPLETE", "UPDATE_COMPLETE", "UPDATE_ROLLBACK_COMPLETE", "IMPORT_COMPLETE",
     "IMPORT_ROLLBACK_COMPLETE"}
)


def next_step(status: str, name: str, region: str, profile: Optional[str] = None) -> str:
    """What to do about a stack in a state that cannot be updated; ``""`` when it can be."""
    aws_tail = f"--stack-name {name} --region {region}{f' --profile {profile}' if profile else ''}"
    if status in _UPDATABLE or status == "REVIEW_IN_PROGRESS":
        return ""
    if status.endswith("_IN_PROGRESS"):
        look = f"Wait for it to finish; to look at it: {command('status', name, region, profile)}"
        stop = {
            "CREATE_IN_PROGRESS": "delete-stack", "UPDATE_IN_PROGRESS": "cancel-update-stack",
        }.get(status)
        return f"{look}\nTo stop it now: aws cloudformation {stop} {aws_tail}" if stop else look
    if status in {"CREATE_FAILED", "ROLLBACK_COMPLETE", "ROLLBACK_FAILED", "DELETE_FAILED"}:
        return (
            "CloudFormation cannot update a stack in this state. Delete it with: "
            f"{command('destroy', name, region, profile)} -- then deploy again."
        )
    if status == "UPDATE_ROLLBACK_FAILED":
        return (
            "Its last update could not be undone. Fix what the stack's events name, then run: "
            f"aws cloudformation continue-update-rollback {aws_tail}"
        )
    if status == "DELETE_COMPLETE":  # deleted while its first deploy was watched
        return "It was stopped and deleted. To deploy it, run the same command again."
    return (
        "Its last update stopped halfway. Undo it with: aws cloudformation rollback-stack "
        f"{aws_tail}"
    )


# --- Following an operation ------------------------------------------------------------------


def _events(aws: Aws, stack_id: str, seen: set[str]) -> list[dict]:
    """The stack's events not in ``seen``, oldest first; they are added to ``seen``. Reading
    by event ID, not by time, keeps a skewed local clock out of it."""
    fresh: list[dict] = []
    for event in aws.pages(
        "cloudformation", "describe_stack_events", "read the stack's events", "StackEvents",
        StackName=stack_id,
    ):
        if event["EventId"] in seen:
            break
        fresh.append(event)
    seen.update(e["EventId"] for e in fresh)
    return fresh[::-1]


def follow(
    aws: Aws, name: str, stack_id: str, seen: set[str], ask: Operator, *,
    profile: Optional[str], sleep: Callable[[float], None],
) -> tuple[str, list[dict]]:
    """Report the stack's events until its operation ends: ``(final status, events)``.

    The end is the stack's OWN event with a finished status. ``DescribeStacks`` can still
    show the state from before the operation right after it was started.
    While an ECS service of the stack starts, it also says why a task of it stopped.
    """
    look = f"To look at it: {command('status', name, aws.region, profile)}"
    events: list[dict] = []
    shown: dict[str, str] = {}
    failures = quiet = polls = 0
    service = service_arn = ""
    since: Any = None  # when this operation reached the service: an older task is not its
    told: set[str] = set()  # why tasks stopped, as said already
    blind = False  # this identity may not read the tasks
    try:
        while True:
            try:
                fresh = _events(aws, stack_id, seen)
                failures = 0
            except CredentialsError as exc:
                raise CredentialsError(
                    f"The AWS credentials expired while waiting. The stack {name} goes on in "
                    f"AWS without this command. Sign in again. {look}", code=exc.code,
                ) from exc
            except DeployError as exc:
                failures += 1
                if failures >= _READ_FAILURES_TOLERATED:
                    raise DeployError(
                        f"{exc}\nThe stack {name} goes on in AWS without this command. {look}",
                        code=exc.code,
                    ) from exc
                fresh = []
            for event in fresh:
                events.append(event)
                status = str(event.get("ResourceStatus"))
                stamp = event.get("Timestamp")
                clock = f"{stamp:%H:%M:%S}  " if isinstance(stamp, datetime) else ""
                if event.get("ResourceType") == "AWS::ECS::Service":
                    service = str(event.get("LogicalResourceId"))
                    service_arn = str(event.get("PhysicalResourceId") or service_arn)
                    since = since or stamp
                    _add_why_no_task(aws, event, since)
                reason = event.get("ResourceStatusReason")
                tail = f"  {reason}" if reason and status.endswith("_FAILED") else ""
                # CloudFormation repeats a resource's IN_PROGRESS event once it has an ID.
                logical = str(event.get("LogicalResourceId"))
                if shown.get(logical) != status or tail:
                    ask.say(f"  {clock}{status:<28} {logical}{tail}")
                shown[logical] = status
                if event.get("PhysicalResourceId") == stack_id and not status.endswith(
                    "_IN_PROGRESS"
                ):
                    return status, events
            quiet = 0 if fresh else quiet + 1
            polls += 1
            starting = {shown.get(name), shown.get(service)} <= {
                "CREATE_IN_PROGRESS", "UPDATE_IN_PROGRESS",
            }
            if starting and not blind and polls % _TASK_POLLS == 0:
                try:
                    stops = _why_tasks_stopped(aws, service_arn, since)
                except DeployError as exc:  # a help only: the deploy goes on without it
                    stops, blind = [], exc.code in DENIED
                for stop in stops:
                    if stop.why in told:
                        continue
                    ask.say(f"  The app's task stopped: {stop.why}")
                    if stop.ran and (log := _log_command(aws, stack_id, "15m", profile)):
                        ask.say(f"  Its log: {log}")
                    if not told:
                        ask.say(
                            "  ECS starts another one. After two failed tasks in a row it gives "
                            "up, and CloudFormation undoes this. "
                            + next_step(shown[name], name, aws.region, profile).replace(
                                "\n", "\n  ")
                        )
                    told.add(stop.why)
            if quiet == _QUIET_POLLS and starting and not told:
                ask.say(
                    "  No news for 10 minutes: the app's task may be failing to start. ECS gives "
                    "up after two tries, and CloudFormation then undoes this. The service's "
                    f"events and stopped tasks say why: open the cluster {name}-cluster in the "
                    f"ECS console. {next_step(shown[name], name, aws.region, profile)}"
                )
            sleep(_POLL_SECONDS)
    except KeyboardInterrupt:
        raise DeployError(
            f"Stopped watching. The stack {name} goes on in AWS without this command. {look}"
        ) from None


class _Stop(NamedTuple):
    why: str
    ran: bool  # its container had started, so the app's log can say more


def _why_tasks_stopped(aws: Aws, service: str, since: Any = None) -> list[_Stop]:
    """Why tasks of the ECS service (an ARN) stopped, oldest first. Failures only: not the task
    of the version before, which a deployment stops ("Scaling activity ..."), and none that was
    made before ``since``."""
    # arn:aws:ecs:<region>:<account>:service/<cluster>/<service>
    parts = service.split("/")
    if len(parts) != 3:
        return []
    doing = "read why the app's task stopped"
    arns = aws.call(
        "ecs", "list_tasks", doing, cluster=parts[1], desiredStatus="STOPPED"
    ).get("taskArns")
    tasks = arns and aws.call(
        "ecs", "describe_tasks", doing, cluster=parts[1], tasks=arns
    ).get("tasks")
    failed = [
        t for t in tasks or ()
        if t.get("stoppedAt") and t.get("group") == f"service:{parts[2]}"
        and "Scaling activity" not in str(t.get("stoppedReason"))
        and not (since and t.get("createdAt") and t["createdAt"] < since)
    ]
    stops = []
    for task in sorted(failed, key=lambda t: t["stoppedAt"]):
        containers = task.get("containers") or ()
        codes = [c["exitCode"] for c in containers if c.get("exitCode") is not None]
        why = [task.get("stoppedReason"), *(c.get("reason") for c in containers)]
        # Not for a container that ECS stopped itself: its code is that of the stop signal.
        if codes and task.get("stopCode") == "EssentialContainerExited":
            why.append(f"(exit code {codes[0]})")
        stops.append(_Stop(" ".join(dict.fromkeys(w for w in why if w)), bool(codes)))
    return stops


def _add_why_no_task(aws: Aws, event: dict, since: Any = None) -> None:
    """Add to a failed ECS service's reason why its last task stopped. CloudFormation says only
    that the circuit breaker was triggered, and a first create then deletes the cluster."""
    reason = str(event.get("ResourceStatusReason") or "")
    if "circuit breaker" not in reason.lower():
        return
    try:
        stops = _why_tasks_stopped(aws, str(event.get("PhysicalResourceId")), since)
    except DeployError:
        return
    if stops:
        event["ResourceStatusReason"] = f"{reason} The app's task stopped: {stops[-1].why}"


def _resources_by_type(aws: Aws, stack: str) -> dict[str, dict]:
    """The stack's resources that exist, by type. Only for a type it has one of."""
    return {
        str(row.get("ResourceType")): row
        for row in aws.pages(
            "cloudformation", "list_stack_resources", "list the stack's resources",
            "StackResourceSummaries", StackName=stack,
        )
        if row.get("ResourceStatus") != "DELETE_COMPLETE"
    }


def _app_security_group(job: _Deploy) -> str:
    """The app's own security group, or ``""`` when that cannot be read."""
    name = "ServiceSecurityGroup" if job.fargate else "HostSecurityGroup"
    try:
        return next(
            (
                str(row.get("PhysicalResourceId") or "")
                for row in job.aws.pages(
                    "cloudformation", "list_stack_resources", "list the stack's resources",
                    "StackResourceSummaries", StackName=job.name,
                )
                if row.get("LogicalResourceId") == name
            ),
            "",
        )
    except DeployError:
        return ""


def _resource_id(rows: Mapping[str, Mapping[str, Any]], kind: str) -> str:
    return str(rows.get(kind, {}).get("PhysicalResourceId") or "")


def _log_command(aws: Aws, stack: str, since: str, profile: Optional[str]) -> str:
    """The command that prints the app's log; ``""`` when the log group is not known."""
    try:
        group = _resource_id(_resources_by_type(aws, stack), "AWS::Logs::LogGroup")
    except DeployError:
        return ""
    return _tail_log(aws, group, since, profile) if group else ""


def _tail_log(aws: Aws, group: str, since: str, profile: Optional[str]) -> str:
    return f"aws logs tail {group} --since {since} {_aws_options(aws.region, profile)}"


def _aws_options(region: str, profile: Optional[str]) -> str:
    """How an ``aws`` command line of this region and profile ends."""
    return f"--region {region}{f' --profile {profile}' if profile else ''}"


def root_causes(events: Sequence[Mapping[str, Any]], stack_id: str) -> list[str]:
    """What failed first, oldest first, without the failures that only followed from it."""
    causes = []
    for event in events:
        status = str(event.get("ResourceStatus"))
        reason = str(event.get("ResourceStatusReason") or "")
        if event.get("PhysicalResourceId") == stack_id:
            if "ROLLBACK" in status:
                break
            continue
        if status.endswith("_FAILED") and "cancelled" not in reason.lower():
            causes.append(
                f"{event.get('LogicalResourceId')} ({event.get('ResourceType')}): {reason}"
            )
    return causes


# --- deploy ----------------------------------------------------------------------------------


class Value(NamedTuple):
    value: str
    origin: str


class _Access(NamedTuple):
    """How the app will be opened."""

    way: str  # SESSION_MANAGER or LOAD_BALANCER
    origin: str
    #: The deployed stack is opened the other way: this update converts it.
    converts: bool = False


@dataclass
class _Undo:
    """What this run made before anything was applied, so that it can be taken back."""

    certificate: str = ""
    change_set: str = ""
    #: The run asked CloudFormation to create the stack's (empty) entry.
    new_stack: bool = False
    #: The change set was, or may have been, executed: nothing is taken back any more.
    applied: bool = False


@dataclass
class _Deploy:
    request: DeployRequest
    aws: Aws
    ask: Operator
    stack: AppStack
    name: str
    template: Template
    account: str = ""
    previous: Optional[dict] = None  # the existing stack's parameters; None for a new stack
    had_tags: Mapping[str, str] = field(default_factory=dict)  # the existing stack's
    notes: list[str] = field(default_factory=list)
    undo: _Undo = field(default_factory=_Undo)
    host_replaced: bool = False  # the update replaces the EC2 host, or may
    others_named: bool = False  # the region's other app stacks were shown
    access: _Access = _Access(SESSION_MANAGER, "")
    #: Every security group of the source; empty when it was not looked up in RDS.
    source_groups: tuple[str, ...] = ()

    @property
    def fargate(self) -> bool:
        return self.stack.target == FARGATE

    @property
    def balanced(self) -> bool:
        """The stack has a load balancer after this run."""
        return self.access.way == LOAD_BALANCER

    @property
    def makes_balancer(self) -> bool:
        """This run creates the load balancer: with a new stack, or in one that had none."""
        return self.balanced and (self.previous is None or self.access.converts)

    def effective(self, values: Mapping[str, Value], name: str) -> str:
        """What parameter ``name`` will be: given now, else kept, else the default."""
        if name in values:
            return values[name].value
        return (self.previous or {}).get(name, self.template.default(name))


def _balancer_only(request: DeployRequest) -> list[str]:
    """What only a load balancer has, of what was given, each as it was given."""
    given = {o: getattr(request, o.replace("-", "_")) for o in LOAD_BALANCER_OPTIONS}
    return [
        f"{request.origins.get(name, '--set')} {name.removeprefix('set.')}"
        if name.startswith("set.") else request.origin(name)
        for name in load_balancer_options(given, request.set)
    ]


def _choose_access(job: _Deploy) -> _Access:
    """How the app will be opened, and why. Every decision about it is here: a new stack's, an
    update that keeps it, and an update that converts the stack to the other way."""
    request = job.request
    if not job.fargate:
        return job.access
    asked, given = request.access, _balancer_only(request)
    if job.previous is None:
        if asked:
            return _Access(asked, request.origin("access"))
        if given:
            was = "were" if len(given) > 1 else "was"
            return _Access(LOAD_BALANCER, f"because {', '.join(given)} {was} given")
        return _Access(SESSION_MANAGER, f"a new stack's default; the other is {LOAD_BALANCER}")
    has = access_of(job.stack, job.previous)
    if has == SESSION_MANAGER and given and not asked:
        raise UsageError(
            f"{', '.join(given)}: the stack {job.name} has no load balancer; it is opened through "
            f"Session Manager. To give it one, add --access {LOAD_BALANCER}."
        )
    way = asked or has
    return _Access(way, request.origin("access"), converts=way != has)


def _tag_of_aws(key: str) -> bool:
    """AWS's own tags, such as Service Catalog's, stay on a stack, and no request can name them."""
    return key.lower().startswith("aws:")


def check_request(request: DeployRequest) -> None:
    """The option combinations that are wrong whatever AWS holds."""
    if request.source and (
        request.vpc_id or request.source_cidr or request.source_port is not None
    ):
        raise UsageError(
            "--source finds the VPC, address and port itself. Give either --source, or "
            "--vpc-id with --source-cidr and --source-port for a source that is not in RDS."
        )
    if request.access not in (None, SESSION_MANAGER, LOAD_BALANCER):
        raise UsageError(
            f"{request.origin('access')} {request.access!r} is not {SESSION_MANAGER} or "
            f"{LOAD_BALANCER}."
        )
    for key in request.tags:
        if not key or _tag_of_aws(key):
            raise UsageError(f"The tag {key!r} is not allowed: AWS reserves names with aws:.")
    balancer_only = _balancer_only(request)
    if request.target == EC2:
        if request.access == LOAD_BALANCER:
            balancer_only.insert(0, f"{request.origin('access')} {LOAD_BALANCER}")
        if balancer_only:
            raise UsageError(
                f"{', '.join(balancer_only)}: the single EC2 host has no load "
                "balancer; it is reached through an SSM port forward. Leave these out."
            )
    elif request.access == SESSION_MANAGER and balancer_only:
        raise UsageError(
            f"{', '.join(balancer_only)}: only a load balancer has this, and "
            f"{request.origin('access')} is {SESSION_MANAGER}. Leave one of them out."
        )
    if request.certificate and request.self_signed:
        raise UsageError("Give either --certificate or --self-signed, not both.")
    if request.public:
        for name, wanted in (("AlbScheme", "internet-facing"), ("EnableCognitoAuth", "true")):
            if request.set.get(name, wanted) != wanted:
                raise UsageError(
                    f"--public sets {name}={wanted}: a public deployment always asks for a "
                    f"Cognito sign-in. Leave out --set {name}={request.set[name]}."
                )
    if request.public is False and request.set.get("AlbScheme") == "internet-facing":
        raise UsageError(
            f"{request.origin('public')} is false, and AlbScheme=internet-facing puts the app on "
            "the internet. Leave one of them out."
        )
    if request.ai is not None and request.set.get("EnableAiAssist", _text(request.ai)) != _text(
        request.ai
    ):
        raise UsageError(
            f"{request.origin('ai')} is {_text(request.ai)}, and EnableAiAssist="
            f"{request.set['EnableAiAssist']} contradicts it. Leave one of them out."
        )
    if request.self_signed and (
        request.public or request.set.get("AlbScheme") == "internet-facing"
    ):
        raise UsageError(
            "A public deployment does not use a self-signed certificate. Request one from ACM "
            "for a domain you own and give it with --certificate."
        )
    if request.admin_email and not _EMAIL.fullmatch(request.admin_email):
        raise UsageError(f"--admin-email {request.admin_email!r} is not an email address.")
    if request.domain and not _DOMAIN.fullmatch(request.domain.lower()):
        raise UsageError(f"--domain {request.domain!r} is not a DNS name.")


def deploy(
    request: DeployRequest,
    *,
    session: Any,
    ask: Operator,
    template_dir: Optional[Path] = None,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    run: Callable[..., Any] = subprocess.run,
    which: Callable[[str], Optional[str]] = shutil.which,
) -> DeployResult:
    """Create the app stack, or update it when it exists.

    Everything readable is checked first; then the change set is shown and, unless ``--yes``,
    confirmed. Until it is executed every ending, Ctrl-C included, takes back what this run
    made (the change set, a new stack's empty entry, a certificate it created).
    """
    check_request(request)
    if not (ask.interactive or request.yes or request.dry_run):
        raise UsageError(
            "There is no terminal to confirm on. Add --yes to deploy without asking, or "
            "--dry-run to see what would change."
        )
    stack = APP_STACKS[request.target]
    name = request.stack_name or stack.default_name
    check_stack_name(name, stack, new=False)
    template = load_template(stack, template_dir)
    aws = Aws(session, resolve_region(request, session))
    job = _Deploy(request, aws, ask, stack, name, template)
    job.account = _caller_account(aws)

    existing = describe_stack(aws, name)
    if existing is not None:
        status = str(existing.get("StackStatus"))
        if status == "REVIEW_IN_PROGRESS":
            ask.say(f"The stack {name} has a change set that was never applied, and no resources.")
        else:
            if identify(existing) is not stack:
                found = identify(existing)
                raise _not_ours(name) if found is None else UsageError(
                    f"The stack {name} is this tool's {found.label}. Add --target "
                    f"{found.target}, or choose another --stack-name."
                )
            step = next_step(status, name, aws.region, request.profile)
            if status == "ROLLBACK_COMPLETE" and _deletes_the_failed_stack(job, existing, sleep):
                existing = None
            elif step:
                raise DeployError(f"The stack {name} is {status}. {step}")
            else:
                job.previous = stack_parameters(existing)
                job.had_tags = {
                    t["Key"]: t["Value"]
                    for t in existing.get("Tags") or () if not _tag_of_aws(t["Key"])
                }
    if existing is None and not (request.dsql or request.source):  # an update was meant
        found = _app_stacks(aws)
        if found:
            there = str(_no_stack(name, aws.region, found, "deploy", request.profile))
            if not ask.interactive:
                raise UsageError(f"{there}\nFor a new app, give --dsql and --source.")
            ask.say(f"{there}\nTo update one of them, stop here and run its command. For a new app:")
            job.others_named = True
    if job.previous is None:
        check_stack_name(name, stack, new=True)
    # After the stack is identified: a missing --target must not read as an unknown parameter.
    for key, value in request.set.items():
        template.check(key, value, request.origins.get(f"set.{key}", "--set"))

    ask.say(
        f"{'Updating' if job.previous is not None else 'Creating'} the {stack.label} {name} in "
        f"{aws.region}, account {job.account}."
    )
    job.access = _choose_access(job)
    if job.makes_balancer and job.previous is not None:
        _check_balancer_name(job)
    values = _new_values(job) if job.previous is None else _updated_values(job)
    if not job.balanced and (job.previous is None or job.access.converts) and not which(PLUGIN):
        job.notes.append(
            f"Opening the app needs the program {PLUGIN}, which this machine does not have yet. "
            f"{how_to_install_plugin()}"
        )
    try:
        if job.balanced:
            _certificate(job, values, now(), run)
        for key, value in values.items():
            template.check(key, value.value, value.origin)
        _show_values(job, values)
        running = _apply(job, values, existing, now(), sleep)
    except BaseException:
        _take_back(job, sleep)
        raise
    if running is None:
        _take_back(job, sleep)
        return DeployResult()
    stack_id, seen = running
    status, events = follow(
        aws, name, stack_id, seen, ask, profile=request.profile, sleep=sleep
    )
    if status not in {"CREATE_COMPLETE", "UPDATE_COMPLETE"}:
        raise _failed(job, status, root_causes(events, stack_id))
    ready = not job.fargate and job.previous is None and _wait_for_the_host(job, sleep)
    ask.say("")
    ask.say(f"Done: {name} is {status}{', and the app is ready' if ready else ''}.")
    look = command("status", name, aws.region, request.profile)
    try:
        _say_how_to_reach(job, values, stack_outputs(describe_stack(aws, name) or {}))
        ask.say(f"To see its state and address again: {look}")
    except DeployError as exc:  # the deploy itself succeeded
        ask.say(f"Its address could not be read ({exc}) To see it: {look}")
    if job.previous is not None:
        return DeployResult()
    return DeployResult(
        created=True, inputs=_inputs(job, values),
        can_open=not job.balanced and (job.fargate or ready),
    )


def _deletes_the_failed_stack(
    job: _Deploy, stack: Mapping[str, Any], sleep: Callable[[float], None]
) -> bool:
    """Offer to delete a stack whose first create failed and was undone: nothing of it can be
    used, and CloudFormation takes no update of it. ``False`` when it is still there."""
    request, aws, ask, name = job.request, job.aws, job.ask, job.name
    if (
        request.yes or request.dry_run or not ask.interactive
        or stack.get("EnableTerminationProtection")
    ):
        return False
    check_stack_name(name, job.stack, new=True)
    ask.say(f"The stack {name} is ROLLBACK_COMPLETE: its first deploy failed and was undone.")
    if not job.fargate:
        try:
            volume = _resource_id(_resources_by_type(aws, name), "AWS::EC2::Volume")
        except DeployError:
            ask.say("If it left a state volume, that volume bills until you delete it.")
        else:
            if volume:
                ask.say(
                    f"It leaves the state volume {volume}, which bills until you delete it: aws ec2 "
                    f"delete-volume --volume-id {volume} "
                    f"{_aws_options(aws.region, request.profile)}"
                )
    if not ask.confirm(f"Delete the failed stack {name} and deploy again?"):
        return False
    _delete(aws, name, str(stack["StackId"]), ask, request.profile, sleep)
    return True


def _caller_account(aws: Aws) -> str:
    # First a call of our own, so that missing or expired credentials say so.
    aws.call("sts", "get_caller_identity", "read which AWS account these credentials are for")
    try:
        return get_account_id(aws.client("sts"))
    except S3ProvisionError as exc:
        raise DeployError(str(exc)) from exc


def _option_values(job: _Deploy) -> dict[str, Value]:
    """The parameters the options set by themselves, ``--set`` last."""
    request, values = job.request, {}
    if job.fargate and (job.previous is None or request.access):
        values["AppAccess"] = Value(job.access.way, job.access.origin)
    if request.public:
        values["AlbScheme"] = Value("internet-facing", request.origin("public"))
        values["EnableCognitoAuth"] = Value("true", request.origin("public"))
    elif request.public is False and job.balanced:
        values["AlbScheme"] = Value("internal", request.origin("public"))
    # An empty value is one that was given: it clears what the stack has.
    if request.admin_email is not None:
        values["CognitoAdminEmail"] = Value(request.admin_email, request.origin("admin-email"))
    if request.domain is not None:
        values["AppDomainName"] = Value(request.domain.lower(), request.origin("domain"))
    if request.allow_cidr:
        origin = request.origin("allow-cidr")
        values["AllowedIngressCidr"] = Value(
            parse_ingress_cidr(request.allow_cidr, origin), origin
        )
    if request.certificate:
        values["CertificateArn"] = Value(request.certificate, request.origin("certificate"))
    if request.ai is not None:
        values["EnableAiAssist"] = Value(_text(request.ai), request.origin("ai"))
        if request.ai and not job.effective(values, "BedrockRegion"):
            values["BedrockRegion"] = Value(job.aws.region, "the stack's region")
    for key, value in request.set.items():
        values[key] = Value(value, request.origins.get(f"set.{key}", "--set"))
    return values


def _check_rules(job: _Deploy, values: dict[str, Value]) -> None:
    """The template's own Rules, checked before anything is created; fills in the Cognito
    domain prefix they ask for."""
    if job.balanced:
        cidr = job.effective(values, "AllowedIngressCidr")
        cognito = job.effective(values, "EnableCognitoAuth") == "true"
        # --public also sets the load balancer's scheme, which a deployed one cannot change.
        sign_in = "--set EnableCognitoAuth=true"
        if job.makes_balancer:
            sign_in += " (or --public, to put the app on the internet)"
        if ipaddress.ip_network(cidr, strict=False).prefixlen == 0 and not cognito:
            raise UsageError(
                "AllowedIngressCidr 0.0.0.0/0 would let the whole internet use the app, which "
                "has no sign-in of its own. Narrow --allow-cidr to your own network, or add a "
                f"Cognito sign-in: --admin-email with {sign_in}."
            )
        if cognito:
            if not job.effective(values, "CognitoAdminEmail"):
                raise UsageError(
                    "A Cognito sign-in needs --admin-email: Cognito emails the first user a "
                    "temporary password there, and nobody can sign up alone."
                )
            if not job.effective(values, "CognitoDomainPrefix"):
                values["CognitoDomainPrefix"] = Value(
                    cognito_domain_prefix(job.account, job.aws.region, job.name),
                    "derived from the account, region and stack name",
                )
        elif job.request.admin_email:
            raise UsageError(
                f"--admin-email is the first user of a Cognito sign-in: it needs {sign_in}."
            )
    if job.fargate:
        cpu, memory = (job.effective(values, f"Container{p}") for p in ("Cpu", "Memory"))
        sizes, text = _FARGATE_MEMORY[cpu]
        if float(memory) not in sizes:
            raise UsageError(
                f"Fargate does not run a task with ContainerCpu={cpu} and ContainerMemory="
                f"{memory}: with that CPU, ContainerMemory is {text} (MiB). Give both, such as "
                f"--set ContainerCpu={cpu} --set ContainerMemory={sizes[0]}."
            )
    elif job.effective(values, "SourceMode") == "s3":
        if not job.effective(values, "SourceS3Uri"):
            raise UsageError(
                "--set SourceMode=s3 also needs --set SourceS3Uri=s3://<bucket>/<key>."
            )
    elif (
        job.previous is None
        and "SourceRepoRef" not in values
        and job.effective(values, "SourceRepoUrl") != job.template.default("SourceRepoUrl")
    ):  # the default is a tag of the published repository, which a fork often does not have
        raise UsageError(
            "--set SourceRepoUrl also needs --set SourceRepoRef=<branch or tag of that "
            "repository>, such as main."
        )
    if not (
        job.effective(values, "SourceDbSecurityGroupId") or job.effective(values, "SourceDbCidr")
    ):
        raise UsageError(
            "The app needs a way to the source: give --source, or --source-cidr for a source "
            "that is not in RDS."
        )


def _source_values(job: _Deploy, values: dict[str, Value], source: SourceFacts) -> None:
    """The source's port and security group, and what Connect starts with. One group is enough:
    the rule is matched against every group attached to the database, so any of its groups is
    right."""
    current = (job.previous or {}).get("SourceDbSecurityGroupId", "")
    group = current if current in source.security_groups else source.security_groups[0]
    origin = f"the source DB {source.label}"
    given = values.get("SourceDbSecurityGroupId")
    if given and given.value and given.value not in source.security_groups:
        job.notes.append(
            f"SourceDbSecurityGroupId={given.value} is not a security group of {origin}, "
            f"which has {', '.join(source.security_groups)}. The app can connect only to what has "
            f"{given.value}."
        )
    values.setdefault("SourceDbSecurityGroupId", Value(group, origin))
    values.setdefault("SourceDbPort", Value(str(source.port), origin))
    values.setdefault("SourceDbHost", Value(source.host, origin))
    values.setdefault("SourceDbEngine", Value(source.engine, origin))
    if (job.previous or {}).get("SourceDbCidr"):
        values.setdefault("SourceDbCidr", Value("", origin))


def _typed_source_values(job: _Deploy, values: dict[str, Value]) -> None:
    request = job.request
    if request.source_cidr == "":
        values["SourceDbCidr"] = Value("", request.origin("source-cidr"))
    elif request.source_cidr:
        origin = request.origin("source-cidr")
        values["SourceDbCidr"] = Value(parse_ingress_cidr(request.source_cidr, origin), origin)
        # They belong to the source that the stack had before.
        for parameter in ("SourceDbSecurityGroupId", "SourceDbHost", "SourceDbEngine"):
            if (job.previous or {}).get(parameter):
                values.setdefault(parameter, Value("", origin))
    if request.source_port is not None:
        values["SourceDbPort"] = Value(str(request.source_port), request.origin("source-port"))


def _subnet_values(job: _Deploy, values: dict[str, Value], vpc_id: str) -> list[Subnet]:
    """Find or check the subnets, and return the app's; on an update only what the options name
    is changed."""
    request, previous = job.request, job.previous or {}
    subnets = _mark_unfit(
        job, read_subnets(job.aws, vpc_id), job.effective(values, "InstanceType")
    )
    found = f"found in {vpc_id}"
    given = request.origin("subnets") if request.subnets else found
    if not job.fargate:
        # The address is fixed when the host is created, so only a new host is given one.
        new = job.previous is None and "AssignPublicIp" not in values
        network = choose_host_subnet(
            subnets, job.ask, vpc_id=vpc_id, ids=request.subnets,
            own_ip=new or job.effective(values, "AssignPublicIp") == "ENABLED",
        )
        values["HostSubnetId"] = Value(network.service[0].subnet_id, given)
        if new and network.public_ip:
            values["AssignPublicIp"] = Value("ENABLED", "the host subnet assigns no address itself")
    else:
        def ids(option: tuple[str, ...], parameter: str) -> tuple[str, ...]:
            kept = previous.get(parameter, "")
            return option or tuple(filter(None, kept.split(",")))

        image = job.effective(values, "ContainerImageUri")
        custom_image = _repository(image) != _repository(job.template.default("ContainerImageUri"))
        service_ids = ids(request.subnets, "ServiceSubnetIds")
        if job.balanced:
            alb_ids = ids(request.alb_subnets, "AlbSubnetIds")
            if job.access.converts:  # what the stack has was never used for a load balancer
                alb_ids = request.alb_subnets
                kept = [s for s in subnets if s.subnet_id in service_ids]
                if not request.subnets and len(_zones(kept)) < 2:
                    service_ids = ()  # a load balancer needs two zones, so they are found anew
            network = choose_fargate_network(
                subnets, job.ask, vpc_id=vpc_id,
                internet_facing=job.effective(values, "AlbScheme") == "internet-facing",
                service_ids=service_ids, alb_ids=alb_ids, custom_image=custom_image,
            )
        else:
            network = choose_task_network(
                subnets, job.ask, vpc_id=vpc_id, ids=service_ids, custom_image=custom_image
            )
        if job.previous is None or request.subnets or not service_ids:
            values["ServiceSubnetIds"] = Value(
                ",".join(s.subnet_id for s in network.service), given
            )
            values.setdefault(
                "AssignPublicIp",
                Value("ENABLED" if network.public_ip else "DISABLED", "the task subnets' routes"),
            )
        if job.makes_balancer or not job.balanced or request.alb_subnets:
            origin = request.origin("alb-subnets") if request.alb_subnets else given
            if not job.balanced:
                origin = "the task's: the template asks for them, and uses none"
            values["AlbSubnetIds"] = Value(",".join(s.subnet_id for s in network.alb), origin)
    job.notes.extend(network.notes)
    return network.service


def _size_notes(job: _Deploy, values: Mapping[str, Value], subnets: Sequence[Subnet] = ()) -> None:
    """What a large Full Load needs to know of the task's size and way out. ``subnets``: a new
    app's."""
    cpus = int(job.effective(values, "ContainerCpu")) // 1024
    tables = int(job.effective(values, "FullLoadTableParallelism"))
    if job.previous is None and "ContainerCpu" not in values:
        job.notes.append(
            "The task's size is for evaluation and small loads. For a large Full Load: --set "
            "ContainerCpu=4096 --set ContainerMemory=8192 (about $0.20 an hour in us-east-1, "
            "not $0.05). It can also be given later; the app then restarts."
        )
    elif "ContainerCpu" in values and cpus > tables and tables < 16:
        job.notes.append(
            f"A Full Load loads {tables} tables at once, and the task gets {cpus} vCPUs. To use "
            f"them: --set FullLoadTableParallelism={min(cpus, 16)}, if the source can serve that "
            "many readers."
        )
    if "DsqlEndpoint" not in values and any(s.via == VIA_NAT_GATEWAY for s in subnets):
        job.notes.append(
            "The rows of a Full Load reach Aurora DSQL through a NAT gateway, which costs about "
            "$45 per TB in us-east-1. For a large source, a VPC endpoint for the cluster is "
            "cheaper: see Estimated cost in deploy/DEPLOYMENT.md."
        )


def _dsql_endpoint(job: _Deploy, values: dict[str, Value], vpc_id: str) -> None:
    """The cluster's private host name, when the app's VPC has a VPC endpoint for it: the public
    name often has no route from such a VPC. Without an answer from AWS the public name stays."""
    cluster = _DSQL_ARN.fullmatch(job.effective(values, "DsqlClusterArn"))
    if cluster is None:
        return
    given = values.get("DsqlEndpoint")
    if given is not None:
        if given.value and given.value.partition(".")[0] != cluster[3]:
            raise UsageError(
                f"{given.origin}: DsqlEndpoint={given.value} is not a host name of the cluster "
                f"{cluster[3]}. Give that cluster's, or leave it out to have it looked up."
            )
        return
    try:
        answer = job.aws.call(
            "dsql", "get_vpc_endpoint_service_name", "read the cluster's VPC endpoint service",
            identifier=cluster[3],
        )
        host = str(answer["clusterVpcEndpoint"])
        job.template.check("DsqlEndpoint", host, "Aurora DSQL")
        filters = {"vpc-id": vpc_id, "service-name": str(answer["serviceName"])}
        found = [
            row for row in job.aws.pages(
                "ec2", "describe_vpc_endpoints", "list the VPC's endpoints", "VpcEndpoints",
                Filters=[{"Name": name, "Values": [value]} for name, value in filters.items()],
            )
            if str(row.get("State")).lower() == "available"
        ]
    except (DeployError, KeyError):
        return
    named = [str(row["VpcEndpointId"]) for row in found if row.get("PrivateDnsEnabled")]
    if named:
        values["DsqlEndpoint"] = Value(host, f"Aurora DSQL through the VPC endpoint {named[0]}")
    elif found:
        job.notes.append(
            f"The VPC endpoint {found[0]['VpcEndpointId']} for Aurora DSQL has no private DNS "
            "names, so the app does not use it. To use it, turn on private DNS names for it and "
            f"deploy with --set DsqlEndpoint={host}."
        )


def _choose_missing(job: _Deploy) -> None:
    """Take a first deploy's --dsql and --source from what the region has, where they were not
    given; with nobody to ask, stop and list it."""
    request, ask, region = job.request, job.ask, job.aws.region
    has_group = bool(request.set.get("SourceDbSecurityGroupId"))
    described = bool(request.vpc_id or request.source_cidr or request.source_port is not None)
    needs_source = (
        "A first deploy needs --source <RDS/Aurora identifier or endpoint>, or, for a source "
        "that is not in RDS, --vpc-id with --source-cidr and --source-port."
    )
    if (request.dsql or ask.interactive) and described and not (
        request.vpc_id and request.source_port is not None and (request.source_cidr or has_group)
    ):
        raise UsageError(needs_source)
    if not request.dsql:
        if ask.interactive and not job.others_named:
            ask.say("(To update an existing stack, stop here and check --stack-name and --region.)")
        _choose_listed(
            job, "dsql", "Aurora DSQL cluster", list_dsql_clusters,
            f"There is no stack {job.name} in {region} yet, and a first deploy needs "
            "--dsql <Aurora DSQL cluster ARN, endpoint or identifier>. To update an existing "
            "stack, check --stack-name and --region.",
            f"{region} has no Aurora DSQL cluster in this account. Create one in the source's "
            f"region (aws dsql create-cluster --region {region}), or give the --region it is in.",
        )
    if not (request.source or described):
        _choose_listed(
            job, "source", "source database", list_sources, needs_source,
            f"{region} has no MySQL or PostgreSQL database in RDS for this account. The app runs "
            "in the source's region: give it with --region.",
        )


def _choose_listed(
    job: _Deploy, option: str, label: str, find: Callable[[Aws], list[Candidate]],
    needs: str, none: str,
) -> None:
    """Set ``--option`` to the candidate the operator picks, or to the only one. ``needs`` is
    the stop when nobody can be asked or there is nothing to pick, with the list or ``none``."""
    ask, region = job.ask, job.aws.region
    try:
        found = find(job.aws)
    except DeployError as exc:
        raise UsageError(f"{needs}\nThe {label}s in {region} could not be listed: {exc}") from exc
    usable = [c for c in found if not c.problem]
    if not (usable and ask.interactive):
        raise UsageError(
            f"{needs}\n" + (f"The {label}s in {region}:\n{_bullets(found)}" if found else none)
        )
    left_out = [c for c in found if c.problem]
    if left_out:
        ask.say(f"Left out, because the app cannot use them:\n{_bullets(left_out)}")
    if len(usable) == 1:
        chosen, origin = usable[0], f"the only one in {region}"
        ask.say(f"Using the {label} {chosen.text}, {origin}.")
    else:
        question = f"Which {label} in {region}?"
        chosen = usable[ask.choose(question, [c.text for c in usable])]
        origin = "chosen from the list"
    job.request = replace(
        job.request, **{option: chosen.value}, origins={**job.request.origins, option: origin}
    )


def _new_values(job: _Deploy) -> dict[str, Value]:
    """Every parameter value of a new stack, except a certificate still to be made."""
    # With someone to ask, what is wrong with the command line comes before the questions.
    # Without, what is missing comes first: it can mean a wrong --stack-name or --region.
    if not job.ask.interactive:
        _choose_missing(job)
    request, aws = job.request, job.aws
    values = _option_values(job)
    _early_balancer_check(job, values)
    _choose_missing(job)
    request = job.request
    arn = find_dsql_cluster(aws, parse_dsql(str(request.dsql)), job.account)
    if request.source:
        source = find_source(aws, request.source, job.ask)
        job.source_groups = source.security_groups
        vpc_id, vpc_origin = source.vpc_id, f"the source DB {source.label}"
        _source_values(job, values, source)
    else:
        vpc_id, vpc_origin = str(request.vpc_id), request.origin("vpc-id")
        _typed_source_values(job, values)
    values["DsqlClusterArn"] = Value(arn, request.origin("dsql"))
    values["VpcId"] = Value(vpc_id, vpc_origin)
    ranges = find_vpc(aws, vpc_id, job.account)
    _allowed_range(job, values, ranges)
    _check_rules(job, values)
    subnets = _subnet_values(job, values, vpc_id)
    if job.fargate:
        _dsql_endpoint(job, values, vpc_id)
        _size_notes(job, values, subnets)
    return values


def _allowed_range(job: _Deploy, values: dict[str, Value], ranges: Sequence[str]) -> None:
    """Who can reach a load balancer this run creates, unless an option says it."""
    if not job.makes_balancer or "AllowedIngressCidr" in values:
        return
    if job.request.public:
        values["AllowedIngressCidr"] = Value(
            "0.0.0.0/0", "--public: the Cognito sign-in is the gate; --allow-cidr narrows it"
        )
        return
    values["AllowedIngressCidr"] = Value(ranges[0], "the VPC's own range")
    job.notes.append(
        f"Only addresses in {ranges[0]} can open the app. To open it over a VPN or "
        "Direct Connect with another range, give that range with --allow-cidr"
        + (f" (this VPC also has {', '.join(ranges[1:])})." if ranges[1:] else ".")
    )


def _early_balancer_check(job: _Deploy, values: Mapping[str, Value]) -> None:
    """Stop before any discovery when no load balancer can come of this command line: no
    certificate for it, or an internet-facing one without a word on who can reach it."""
    request = job.request
    if not job.makes_balancer:
        return
    internet_facing = job.effective(values, "AlbScheme") == "internet-facing"
    if not request.certificate:
        if internet_facing:
            raise UsageError(
                "A public deployment needs --certificate <ACM certificate ARN> for a domain you "
                "own."
            )
        if not (request.self_signed or request.dry_run or job.ask.interactive):
            raise UsageError(
                "The load balancer needs an HTTPS certificate: give --certificate <ACM "
                "certificate ARN>, or --self-signed for a self-signed TEST certificate (browsers "
                "warn about it)."
            )
    if internet_facing and not request.public and "AllowedIngressCidr" not in values:
        raise UsageError(
            "An internet-facing load balancer needs --allow-cidr: the range that can open the "
            "app, such as your own public IP address as x.x.x.x/32. Or use --public, which puts "
            "a Cognito sign-in in front of it."
        )


def _without_balancer(job: _Deploy, values: dict[str, Value]) -> None:
    """For a stack that loses its load balancer: what only that used goes back to the template's
    defaults. So nothing of it, such as a range open to the internet, is there again when the
    stack is given a load balancer later."""
    previous, origin = job.previous or {}, "only a load balancer uses it"
    for name in LOAD_BALANCER_PARAMETERS:
        default = job.template.default(name)
        if name != "AlbSubnetIds" and previous.get(name, default) != default:
            values[name] = Value(default, origin)
    values["AlbSubnetIds"] = Value(
        previous.get("ServiceSubnetIds", ""),
        "the task's: the template asks for them, and uses none",
    )
    job.notes.append(
        "This removes the load balancer: its address stops working, and who can open the app is "
        "decided by IAM from then on (ssm:StartSession)."
    )


def _cut_off_from_session_manager(job: _Deploy, vpc_id: str) -> list[str]:
    """The note on task subnets that a stack keeps and that have no way out: behind a load
    balancer the app needed none to Session Manager."""
    kept = (job.previous or {}).get("ServiceSubnetIds", "").split(",")
    try:
        cut_off = [
            str(s) for s in read_subnets(job.aws, vpc_id)
            if s.subnet_id in kept and s.kind == NO_EGRESS
        ]
    except DeployError:
        return []
    return [
        f"{', '.join(cut_off)}: no route to the internet. The app can then be opened only if the "
        "VPC has a VPC endpoint for Session Manager (ssmmessages) with private DNS. This is not "
        "checked."
    ] if cut_off else []


def _repository(image: str) -> str:
    """An image URI without its tag or digest."""
    path = image.partition("@")[0]
    head, _, last = path.rpartition("/")
    return f"{head}/{last.partition(':')[0]}"


def _version(image: str) -> tuple[int, ...]:
    tag = image.partition("@")[0].rpartition(":")[2]
    return tuple(int(p) for p in tag.split(".")) if re.fullmatch(r"\d+(\.\d+)+", tag) else ()


def _updated_values(job: _Deploy) -> dict[str, Value]:
    """Only the parameters this update gives a value; every other one is kept."""
    request, aws, template = job.request, job.aws, job.template
    previous = job.previous or {}
    values = _option_values(job)
    _early_balancer_check(job, values)
    if request.dsql:
        values["DsqlClusterArn"] = Value(
            find_dsql_cluster(aws, parse_dsql(request.dsql), job.account), request.origin("dsql")
        )
    vpc_id = previous.get("VpcId", "")
    if request.source:
        source = find_source(aws, request.source, job.ask)
        job.source_groups = source.security_groups
        if source.vpc_id != vpc_id:
            raise DeployError(
                f"The source is in {source.vpc_id} and the stack {job.name} runs in {vpc_id}. A "
                "stack cannot change its VPC: deploy one for this source under another "
                "--stack-name."
            )
        _source_values(job, values, source)
    else:
        _typed_source_values(job, values)
    if request.vpc_id:
        values["VpcId"] = Value(request.vpc_id, request.origin("vpc-id"))
    keeps_balancer = job.balanced and not job.makes_balancer
    for key in _FIXED_WITH_A_BALANCER if keeps_balancer else ("VpcId",):
        if key in values and values[key].value != previous.get(key, values[key].value):
            raise UsageError(
                f"{values[key].origin}: {key} cannot change from {previous[key]} to "
                f"{values[key].value} on a deployed stack. Deploy a new one under another "
                "--stack-name, or destroy this one first."
            )
    if job.fargate:
        _image_value(job, values)
    if job.access.converts:
        if job.balanced:
            _allowed_range(job, values, find_vpc(aws, vpc_id, job.account))
        else:
            _without_balancer(job, values)
            if not request.subnets:  # new subnets get this check below
                job.notes.extend(_cut_off_from_session_manager(job, vpc_id))
        job.notes.append(  # the app finds a browser's work by a cookie of the address's host
            "The app gets a new address, and a browser starts a new session there. Finish a "
            "running migration first."
        )
        if request.origin("access") == "--access":
            also = (
                "" if job.balanced
                else ", and take out what is only for a load balancer (certificate, allow-cidr, "
                "alb-subnets)"
            )
            job.notes.append(
                "This changes how the app is opened. If you deploy it from a config file, set "
                f'access = "{job.access.way}" there too{also}.'
            )
    _check_rules(job, values)
    chooses_network = bool(
        request.subnets or request.alb_subnets or (job.fargate and job.makes_balancer)
    )
    if chooses_network:
        _subnet_values(job, values, vpc_id)
    # Another cluster has another name.
    if job.fargate and (chooses_network or request.dsql or "DsqlEndpoint" in values):
        _dsql_endpoint(job, values, vpc_id)
    if job.fargate:
        _size_notes(job, values)
    for key, value in previous.items():
        if key in template.parameters and key not in values:
            try:
                template.check(key, value, "This version's template")
            except UsageError as exc:
                raise UsageError(
                    f"{exc} That is the value the stack has; give a new one with --set {key}=..."
                ) from exc
    return values


def _image_value(job: _Deploy, values: dict[str, Value]) -> None:
    """Move a stack on the project's published image to this checkout's version of it."""
    current = (job.previous or {}).get("ContainerImageUri", "")
    if "ContainerImageUri" in values or not current:
        return
    published = job.template.default("ContainerImageUri")
    if _repository(current) != _repository(published):
        job.notes.append(
            f"The stack runs its own image, {current}, which is kept. To change it: --set "
            "ContainerImageUri=<image>."
        )
        if "MskEgressCidr" in (job.previous or {}):
            job.notes.append(
                "If that image is v0.1.617 or earlier, it cannot deploy CDC infrastructure with "
                "this template, nor start CDC from PostgreSQL. If you use CDC, answer no and give "
                "a copy of this version's image."
            )
        return
    if current == published:
        return
    values["ContainerImageUri"] = Value(published, "this checkout's version")
    if _version(current) > _version(published) > ():
        job.notes.append(
            f"This checkout is OLDER than what the stack runs ({current}): the update moves the "
            "app back, and an older version may not read the sessions a newer one saved. Update "
            "the checkout (git pull) unless you mean to."
        )


def _certificate(
    job: _Deploy, values: dict[str, Value], now: datetime, run: Callable[..., Any]
) -> None:
    """Check the certificate that was given, or find or create the self-signed TEST one."""
    request, aws, ask = job.request, job.aws, job.ask
    if "CertificateArn" in values:
        job.notes.extend(
            check_certificate(
                aws, values["CertificateArn"].value,
                internet_facing=job.effective(values, "AlbScheme") == "internet-facing",
                domain=job.effective(values, "AppDomainName"),
            )
        )
        return
    if not (job.makes_balancer or request.self_signed):
        return  # the stack keeps its certificate
    if job.effective(values, "AlbScheme") == "internet-facing":
        raise UsageError(
            "A public deployment does not use a self-signed certificate. Give one from ACM with "
            "--certificate."
        )
    existing = find_self_signed(aws, now, prefer=(job.previous or {}).get("CertificateArn", ""))
    if not (request.self_signed or request.dry_run):  # ask.interactive: checked earlier
        what = (
            f"Use the self-signed TEST certificate this tool imported before ({existing})?"
            if existing
            else "Create a self-signed TEST certificate and import it into ACM?"
        )
        if not ask.confirm(
            "The load balancer needs an HTTPS certificate, and --certificate was not given. "
            f"{what} Browsers warn about it."
        ):
            raise Declined(
                "Nothing was deployed. Give a certificate from ACM with --certificate <ARN>."
            )
    if existing:
        values["CertificateArn"] = Value(existing, "the self-signed TEST certificate from before")
    elif request.dry_run:
        # Only the ARN's form matters to a change set that is never executed.
        values["CertificateArn"] = Value(
            f"arn:aws:acm:{aws.region}:{job.account}:certificate/"
            "00000000-0000-0000-0000-000000000000",
            "a placeholder: a dry run creates no certificate",
        )
    else:
        arn = import_self_signed(aws, run)
        job.undo.certificate = arn
        values["CertificateArn"] = Value(arn, "a self-signed TEST certificate, just created")


def _show_values(job: _Deploy, values: Mapping[str, Value]) -> None:
    ask, previous = job.ask, job.previous
    unused = LOAD_BALANCER_PARAMETERS if job.fargate and not job.balanced else ()
    ask.say("")
    ask.say("Values:")
    if previous is None:
        for key in job.template.parameters:
            shown = values.get(key) or Value(job.template.default(key), "the template's default")
            if shown.value and key not in unused:
                ask.say(f"  {key} = {shown.value}  ({shown.origin})")
    else:
        changed = {k: v for k, v in values.items() if v.value != previous.get(k)}
        for key, value in changed.items():
            was = previous.get(key)
            before = f"{was or '(empty)'} -> " if was is not None else ""
            ask.say(f"  {key} = {before}{value.value or '(empty)'}  ({value.origin})")
        kept = sum(k in job.template.parameters and k not in changed for k in previous)
        ask.say(f"  {kept} other parameters keep the values the stack has.")
        for key in job.template.parameters:
            if key not in previous and key not in values and key not in unused:
                default = job.template.default(key) or "(empty)"
                ask.say(f"  {key} = {default}  (new in this version, the template's default)")
    new = {k: v for k, v in job.request.tags.items() if job.had_tags.get(k) != v}
    if new:
        ask.say(f"  Tags: {', '.join(f'{k}={v}' for k, v in new.items())}")
    for note in job.notes:
        ask.say(f"Note: {note}")
    ask.say("")


# --- Does the source let the app in? ---------------------------------------------------------


class SourceAccess(NamedTuple):
    accepts: bool
    lines: tuple[str, ...]  # what was found and, unless it accepts, the commands that fix it


def _source_access(
    job: _Deploy, values: Mapping[str, Value], app_group: str = ""
) -> Optional[SourceAccess]:
    """Whether the source's security groups let in the subnets the app runs in, or
    ``app_group``, the app's own security group, once there is one.

    ``None`` when there is nothing to check: no group is known (a source given by its address
    range) or the one given is not the source's, or an update changes neither the source nor
    the subnets. It reads with the
    operator's own credentials and never raises: what cannot be read is said. Nothing here, or
    anywhere in the tool, changes the source's security groups.
    """
    aws, previous = job.aws, job.previous
    subnets = "ServiceSubnetIds" if job.fargate else "HostSubnetId"
    group = job.effective(values, "SourceDbSecurityGroupId")
    if not group or previous is not None and all(
        key not in values or values[key].value == previous.get(key)
        for key in ("SourceDbSecurityGroupId", "SourceDbPort", subnets)
    ):
        return None
    groups = job.source_groups or (group,)
    if group not in groups:  # the app's own rule leads elsewhere, so the source's say nothing
        return None
    port = int(job.effective(values, "SourceDbPort"))
    unsure = []
    if not job.source_groups:
        unsure.append(f"only {group} was checked, and the database can have other groups")
    ranges: list[str] = []
    rules: list[dict] = []
    try:
        ranges = [
            str(row["CidrBlock"])
            for row in aws.pages(
                "ec2", "describe_subnets", "read the app's subnets", "Subnets",
                SubnetIds=job.effective(values, subnets).split(","),
            )
        ]
        rules = list(
            aws.pages(
                "ec2", "describe_security_group_rules",
                "read the rules of the source's security groups", "SecurityGroupRules",
                Filters=[{"Name": "group-id", "Values": list(groups)}],
            )
        )
    except DeployError as exc:
        unsure.append(str(exc).rstrip("."))
    opened = []
    for rule in rules:
        if rule.get("IsEgress") or not _lets_in(rule, port):
            continue
        if rule.get("CidrIpv4"):
            opened.append(ipaddress.IPv4Network(rule["CidrIpv4"], strict=False))
        elif rule.get("PrefixListId"):
            unsure.append(f"a rule of {rule.get('GroupId')} names a prefix list")
        elif app_group and rule.get("ReferencedGroupInfo", {}).get("GroupId") == app_group:
            return SourceAccess(
                True, (f"The source already accepts the app: {rule.get('GroupId')} lets in TCP "
                       f"{port} from the app's security group {app_group}.",),
            )
        elif rule.get("ReferencedGroupInfo") and previous is not None and not app_group:
            # A new stack's security group does not exist yet, so no rule can name it.
            unsure.append(f"a rule of {rule.get('GroupId')} names another security group")
    opened = list(ipaddress.collapse_addresses(opened))
    closed = [r for r in ranges if not any(ipaddress.IPv4Network(r).subnet_of(n) for n in opened)]
    named = ", ".join(groups)
    if ranges and not closed:
        return SourceAccess(
            True, (f"The source already accepts the app: {named} {'let' if groups[1:] else 'lets'} "
                   f"in TCP {port} from {', '.join(ranges)}.",),
        )
    wanted = f"TCP {port} from {', '.join(closed) or 'the subnets of the app'}"
    found = f"The source does not accept the app yet: no rule of {named} lets in {wanted}."
    if unsure:
        found = (
            "Whether the source accepts the app could not be told for certain: "
            f"{'; '.join(dict.fromkeys(unsure))}. It has to let in {wanted}."
        )
    profile = f" --profile {shlex.quote(job.request.profile)}" if job.request.profile else ""
    return SourceAccess(
        False,
        (
            f"{found} This tool does not change the source"
            f"{': if a rule is missing,' if unsure else ':'} someone who may change {group} "
            f"{'runs:' if closed else 'adds it.'}",
            *(
                f"  aws ec2 authorize-security-group-ingress --group-id {group} --protocol tcp "
                f"--port {port} --cidr {cidr} --region {aws.region}{profile}"
                for cidr in closed
            ),
        ),
    )


def _lets_in(rule: Mapping[str, Any], port: int) -> bool:
    protocol = str(rule.get("IpProtocol"))
    return protocol == "-1" or (
        protocol == "tcp" and int(rule.get("FromPort", -1)) <= port <= int(rule.get("ToPort", -1))
    )


# --- The change set --------------------------------------------------------------------------


def stage_template(aws: Aws, account: str, template: Template) -> str:
    """Upload the template to the tool's managed bucket, which this account is checked to
    own, under a key that names its content; the regional URL CloudFormation reads it from."""
    body = template.body.encode("utf-8")
    key = f"cfn-templates/{hashlib.sha256(body).hexdigest()[:16]}/{template.path.name}"
    s3 = aws.client("s3")
    try:
        name = ensure_plugin_bucket(s3, account, aws.region)
    except S3ProvisionError as exc:
        raise DeployError(f"The template could not be staged: {exc}") from exc
    bucket = OwnedBucket(
        s3, name, account, remedy=managed_bucket_remedy(name, account, aws.region)
    )
    try:
        bucket.put(key, body)
    except Exception as exc:  # noqa: BLE001 - reported with the bucket's own remedy
        reason = refusal_text(exc, bucket) or _first_line(exc)
        raise DeployError(
            f"The template could not be staged in the S3 bucket {name}: {reason}"
        ) from exc
    return f"https://{name}.s3.{aws.region}.amazonaws.com/{key}"


def _tags(job: _Deploy) -> list[dict]:
    """Every tag of the stack after this run. CloudFormation replaces the whole list, so an
    update gives the ones the stack has, too."""
    return [{"Key": k, "Value": v} for k, v in {**job.had_tags, **job.request.tags}.items()]


def _change_set_parameters(job: _Deploy, values: Mapping[str, Value]) -> list[dict]:
    rows: list[dict] = []
    for key in job.template.parameters:
        if key in values:
            rows.append({"ParameterKey": key, "ParameterValue": values[key].value})
        elif job.previous is not None and key in job.previous:
            rows.append({"ParameterKey": key, "UsePreviousValue": True})
    return rows


def _apply(
    job: _Deploy, values: Mapping[str, Value], existing: Optional[dict], now: datetime,
    sleep: Callable[[float], None],
) -> Optional[tuple[str, set[str]]]:
    """Make the change set, show it, ask, and execute it: the stack's ID and the IDs of its
    events from before it ran. ``None`` when there is nothing to follow: no change, or a dry run."""
    request, aws, ask, name = job.request, job.aws, job.ask, job.name
    if request.dry_run:
        ask.say(
            "Dry run: no resource of the stack is created or changed. To read the changes, the "
            "tool uploads the template to its own S3 bucket (created if this account has none "
            "yet) and makes a CloudFormation change set, which it removes again."
        )
    url = stage_template(aws, job.account, job.template)
    change_set = f"dsql-toolkit-{now:%Y%m%d%H%M%S}"
    job.undo.change_set = change_set
    job.undo.new_stack = existing is None
    made = aws.call(
        "cloudformation", "create_change_set", "make the change set",
        StackName=name, ChangeSetName=change_set, TemplateURL=url,
        ChangeSetType="CREATE" if job.previous is None else "UPDATE",
        Parameters=_change_set_parameters(job, values),
        Capabilities=["CAPABILITY_IAM", "CAPABILITY_NAMED_IAM"], Tags=_tags(job),
    )
    stack_id = str(made["StackId"])
    for _ in range(_CHANGE_SET_POLLS):
        answer = aws.call(
            "cloudformation", "describe_change_set", "read the change set",
            ChangeSetName=change_set, StackName=stack_id,
        )
        status, reason = str(answer.get("Status")), str(answer.get("StatusReason") or "")
        if status in {"CREATE_COMPLETE", "FAILED"}:
            break
        sleep(2.0)
    else:
        raise DeployError("CloudFormation did not finish the change set in time. Try again.")
    if status == "FAILED":
        if "didn't contain changes" in reason or "No updates are to be performed" in reason:
            ask.say(f"No changes: the stack {name} is already as this command asks.")
            _say_what_the_host_runs(job, values, [])
            return None
        raise _refused(aws, str(made["Id"]), reason)
    changes = [
        item["ResourceChange"]
        for item in aws.pages(
            "cloudformation", "describe_change_set", "read the change set", "Changes",
            ChangeSetName=change_set, StackName=stack_id,
        )
        if item.get("ResourceChange")
    ]
    changes = _without_effects_of_tags(changes)
    if not job.fargate:
        changes = _host_restarts_only(changes)
    risky = _show_changes(ask, changes)
    if _updates_an_older_host(job):
        risky.append("the host's access to Kafka, which its Start CDC needs")
    _say_what_the_host_runs(job, values, changes)
    access = _source_access(job, values)
    if access:
        for line in ("", *access.lines):
            ask.say(line)
        if not access.accepts and job.previous is None:
            ask.say("This can be done while the stack is being created.")
        ask.say("")
    ends = None
    if job.previous is not None and any(_restarts_the_app(c, job.fargate) for c in changes):
        ends = _running_job(aws, job.account, name) if job.fargate else None
        for line in _what_ends(ends, f"The update {'restarts' if job.fargate else 'can restart'} the app"):
            ask.say(line)
    if job.previous is None and not job.others_named:
        others = [s for s in _app_stacks(aws) if s.get("StackStatus") in _UPDATABLE]
        if others:
            ask.say(
                f"Note: this tool already has an app in {aws.region}, and this deploy makes "
                "another one. To update the one that is there instead of this:\n"
                f"{_named(others, 'deploy', aws.region, request.profile)}"
            )
    if request.dry_run:
        ask.say("Dry run: stopped here.")
        return None
    if risky and request.yes:
        raise DeployError(
            "Stopped, because of --yes: the update would replace or remove "
            f"{', '.join(risky)}. Nothing was changed. Run it again without --yes to decide."
        )
    if ends and ends.known and request.yes:
        raise DeployError(f"{_STOPPED_FOR_A_JOB} Nothing was changed. {_WAIT_OR_DECIDE}")
    if risky:
        ask.say(f"WARNING: this replaces or removes {', '.join(risky)}.")
    if not request.yes and not ask.confirm(
        f"Apply this to {name}{', and end the running job' if ends else ''}?"
    ):
        raise Declined("Declined: nothing was deployed.")
    seen: set[str] = set()
    _events(aws, stack_id, seen)
    job.undo.applied = True
    unknown = (
        "It is not known whether the change set was applied: "
        f"{command('status', name, aws.region, request.profile)}"
    )
    try:
        aws.call(
            "cloudformation", "execute_change_set", "apply the change set",
            ChangeSetName=change_set, StackName=stack_id, ClientRequestToken=change_set,
        )
    except DeployError as exc:
        # AWS answered no: nothing runs. Without an answer it may run, and nothing it may
        # need is taken away. That is also so when a repeated request, which boto3 sends by
        # itself, finds the change set no longer waiting: the first one may have started it.
        refused = bool(exc.code) and "InvalidChangeSetStatus" not in exc.code
        job.undo.applied = not refused
        if refused:
            raise
        raise DeployError(f"{exc} {unknown}") from exc
    except KeyboardInterrupt:
        raise DeployError(f"Stopped. {unknown}") from None
    ask.say("")
    ask.say("Applying. This takes a few minutes.")
    return stack_id, seen


_STOPPED_FOR_A_JOB = "Stopped, because of --yes: a job is running in the app, and this ends it."
_WAIT_OR_DECIDE = "Run it again when the job has ended, or without --yes to decide."


def _restarts_the_app(change: Mapping[str, Any], fargate: bool) -> bool:
    """Whether a change makes ECS start a new task, which one of the service or the task
    definition does, or can restart the host. New tags do neither."""
    return list(change.get("Scope") or ()) != ["Tags"] and (
        not fargate or change.get("LogicalResourceId") in ("Service", "TaskDefinition")
    )


def _without_effects_of_tags(changes: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """``changes``, without what is listed only because a resource it refers to changes, where
    that one changes in its tags only.

    CloudFormation does not know a changed resource's ID or ARN in advance, so a new tag on a
    security group is listed as a change of the service too, and as "may be replaced" for a
    rule of the group. A tag changes no ID, name or ARN.
    """
    changes = list(changes)
    while True:
        tagged = {
            str(c.get("LogicalResourceId")) for c in changes if list(c.get("Scope") or ()) == ["Tags"]
        }
        left = [_without_causes(change, tagged) for change in changes]
        if left == changes:
            return changes
        changes = left


def _without_causes(change: Mapping[str, Any], names: set[str]) -> Mapping[str, Any]:
    """``change`` without the details that only follow from a change of ``names``."""
    details = list(change.get("Details") or ())
    kept = [
        d for d in details
        if d.get("Evaluation") != "Dynamic"
        or str(d.get("CausingEntity") or "").partition(".")[0] not in names
    ]
    if len(kept) == len(details):
        return change
    targets = [d.get("Target") or {} for d in kept]
    recreated = any(t.get("RequiresRecreation") not in (None, "Never") for t in targets)
    return {
        **change, "Details": kept,
        "Scope": sorted({str(t.get("Attribute")) for t in targets}) or ["Tags"],
        "Replacement": change.get("Replacement") if recreated else "False",
    }


def _running_job(aws: Aws, account: str, name: str) -> Optional[RunningJob]:
    """The job the app of the Fargate stack ``name`` is running, if that can be read."""
    try:
        service = _resource_id(_resources_by_type(aws, name), "AWS::ECS::Service")
        task = app_task(aws, service) if service.count("/") == 2 else None
    except DeployError:
        return None
    if task is None or task.created is None:
        return None
    return running_job(
        aws.client("s3"), account, aws.region, stack=name, since=task.created
    )


def _what_ends(job: Optional[RunningJob], what: str, retry: bool = True) -> list[str]:
    """What the operator is told before the app is restarted, or deleted (no ``retry``)."""
    if job is None:
        return [
            f"{what}: a Full Load or Validation running in it is interrupted. Finish or stop "
            "running jobs first."
        ]
    whose = "" if job.known else " It may be another app's: this version of the app does not say."
    if not job.full_load:
        after = "What it already started in AWS, such as a CDC deployment, goes on."
    elif retry:
        after = (
            "Tables that are done stay. A table that is being loaded is read again from its "
            "start when you retry it."
        )
    else:
        after = "The rows already loaded stay in Aurora DSQL. A new app does not continue this load."
    return [f"WARNING: {job.text}{whose}", f"{what} and ends it. {after}"]


# CloudFormation says "Conditional" for these two: they replace an instance-store host and only
# restart an EBS-backed one, which every Amazon Linux 2023 host is (tried on AWS: a new
# InstanceType kept the host and its state volume).
_RESTART_ONLY = frozenset({"InstanceType", "UserData"})


def _host_restarts_only(changes: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """``changes``, with "Conditional" cleared on the host when nothing but
    :data:`_RESTART_ONLY` causes it, and on what may be replaced only because the host may."""

    def causes(change: Mapping[str, Any]) -> list[tuple[str, str]]:
        return [
            (str((d.get("Target") or {}).get("Name")), str(d.get("CausingEntity") or ""))
            for d in change.get("Details") or ()
            if (d.get("Target") or {}).get("RequiresRecreation") != "Never"
        ]

    hosts = {
        str(c.get("LogicalResourceId"))
        for c in changes
        if c.get("ResourceType") == "AWS::EC2::Instance"
        and c.get("Replacement") == "Conditional"
        and causes(c)
        and all(name in _RESTART_ONLY for name, _ in causes(c))
    }

    def settled(change: Mapping[str, Any]) -> bool:
        if change.get("Replacement") != "Conditional":
            return False
        if change.get("LogicalResourceId") in hosts:
            return True
        because = causes(change)
        return bool(because) and all(by.split(".")[0] in hosts for _, by in because)

    return [{**c, "Replacement": "False"} if settled(c) else c for c in changes]


def _updates_an_older_host(job: _Deploy) -> bool:
    """Is this the update of a host whose stack v0.1.617 or earlier deployed?"""
    return not job.fargate and "MskEgressCidr" in (job.previous or {})


def _say_what_the_host_runs(
    job: _Deploy, values: Mapping[str, Value], changes: Sequence[Mapping[str, Any]]
) -> None:
    """A host installs the app at its first boot only: what this update means for its version."""
    if job.fargate or job.previous is None:
        return
    replaced = {
        str(c.get("Replacement"))
        for c in changes
        if c.get("ResourceType") == "AWS::EC2::Instance" and c.get("Action") == "Modify"
    }
    job.host_replaced = bool(replaced & {"True", "Conditional"})
    instead = (
        "CloudFormation attaches the state volume to the new host while the old one still has it, "
        "so the update fails and is rolled back. Deploy a new stack with another --stack-name (it "
        "does not have this host's saved sessions), then destroy this one."
    )
    if "True" in replaced and not job.request.dry_run:
        raise DeployError(
            "Stopped: this update replaces the host, which cannot work. The template takes the "
            "latest Amazon Linux image, so any update replaces the host once AWS has published "
            f"a newer one. {instead} Nothing was changed."
        )
    if job.host_replaced:
        does = "replaces the host." if "True" in replaced else "may replace the host. If it does:"
        job.ask.say(f"WARNING: this update {does} {instead}")
    if "True" not in replaced:
        job.ask.say(
            "Note: the host installs the app and its settings at first boot only: this update "
            "does not move it to a newer version. Deploy a new stack for that."
        )
        if _updates_an_older_host(job):
            # The app of such a host connects to Kafka itself, which this template does not allow.
            job.ask.say(
                "WARNING: this host runs v0.1.617 or earlier, and this update takes away the "
                "access to Kafka that its Start CDC needs. If you use CDC on this host, answer "
                "no and deploy a new stack with another --stack-name instead."
            )


def _refused(aws: Aws, change_set_id: str, reason: str) -> DeployError:
    """Why CloudFormation refused a change set. Its status names the failed check only; the
    resource and property are in the change set's events, which go when it is removed."""
    found = []
    try:
        for event in aws.pages(
            "cloudformation", "describe_events", "read why the change set was refused",
            "OperationEvents", ChangeSetName=change_set_id,
        ):
            # A WARN finding does not refuse anything.
            if event.get("ValidationStatus") != "FAILED" or (
                event.get("ValidationFailureMode") == "WARN"
            ):
                continue
            logical, kind = event.get("LogicalResourceId"), event.get("ResourceType")
            found.append(f"  - {logical} ({kind}): {event.get('ValidationStatusReason')}")
            if logical == "CdcDeployRole":
                found.append(
                    "    This role is named after the stack, and IAM role names are shared by "
                    "all regions of an account: a stack of this name in another region has it. "
                    "Use another --stack-name."
                )
    except DeployError as exc:
        found.append(f"  - {exc}")
    return DeployError("\n".join([f"CloudFormation refused the change set: {reason}", *found]))


def _show_changes(ask: Operator, changes: Sequence[Mapping[str, Any]]) -> list[str]:
    """Print the changes; the replaced or removed resources that hold state or an address."""
    signs = {"Add": "+", "Remove": "-", "Modify": "~"}
    risky = []
    ask.say(f"Changes ({len(changes)}):" if changes else "No resource changes.")
    for change in changes:
        action = str(change.get("Action"))
        logical, kind = str(change.get("LogicalResourceId")), str(change.get("ResourceType"))
        replaced = {"True": "REPLACED", "Conditional": "MAY BE REPLACED"}.get(
            str(change.get("Replacement"))
        )
        effect = "REMOVED" if action == "Remove" else replaced if action == "Modify" else None
        ask.say(
            f"  {signs.get(action, '?')} {logical} ({kind}){f'  {effect}' if effect else ''}"
        )
        if effect and kind in _PROTECTED_TYPES:
            risky.append(f"{logical} ({_PROTECTED_TYPES[kind]})")
    return risky


def _take_back(job: _Deploy, sleep: Callable[[float], None]) -> None:
    """Remove what this run made and did not apply. A leftover is named, never raised over
    the reason the run ended."""
    undo, aws, ask = job.undo, job.aws, job.ask
    if undo.applied or not (undo.change_set or undo.certificate):
        return
    try:
        ask.say("Removing what this run made and did not apply...")
        if undo.change_set:
            try:
                _delete_change_set(aws, job.name, undo, sleep)
            except DeployError as exc:
                ask.say(
                    f"The unapplied change set {undo.change_set} of {job.name} may be left in "
                    f"CloudFormation ({exc}). It changes nothing by itself."
                )
            undo.change_set = ""
        if undo.certificate:
            try:
                aws.call(
                    "acm", "delete_certificate", "delete the certificate",
                    CertificateArn=undo.certificate,
                )
                ask.say("Deleted the self-signed certificate this run created.")
            except DeployError as exc:
                ask.say(
                    f"The self-signed certificate {undo.certificate} is left in ACM ({exc}). The "
                    "next --self-signed deploy uses it."
                )
            undo.certificate = ""
    except KeyboardInterrupt:
        ask.say("The removal was interrupted. In AWS there may be left:")
        if undo.change_set:
            entry = f", and the empty stack entry {job.name}" if undo.new_stack else ""
            ask.say(
                f"  - the change set {undo.change_set} of {job.name}{entry}. They change nothing "
                "by themselves, and a new deploy under this name still works."
            )
        if undo.certificate:
            ask.say(
                f"  - the self-signed certificate {undo.certificate}. The next --self-signed "
                "deploy uses it."
            )


def _delete_change_set(
    aws: Aws, name: str, undo: _Undo, sleep: Callable[[float], None]
) -> None:
    where = {"ChangeSetName": undo.change_set, "StackName": name}
    try:
        # Also the proof that the stack's empty entry is this run's own.
        stack_id = str(
            aws.call(
                "cloudformation", "describe_change_set", "read the change set", **where
            )["StackId"]
        )
    except DeployError as exc:
        if exc.code in {"ChangeSetNotFound", "ChangeSetNotFoundException", "ValidationError"}:
            return  # it was never made
        raise
    for attempt in range(10):
        try:
            aws.call("cloudformation", "delete_change_set", "delete the change set", **where)
            break
        except DeployError as exc:  # still being created: it cannot be deleted yet
            if "InvalidChangeSetStatus" not in exc.code or attempt == 9:
                raise
            sleep(3.0)
    if undo.new_stack:
        stack = describe_stack(aws, stack_id)
        if stack and stack.get("StackStatus") == "REVIEW_IN_PROGRESS":
            aws.call(
                "cloudformation", "delete_stack", "remove the stack's empty entry",
                StackName=stack_id,
            )


# --- After the change set ran ----------------------------------------------------------------


def _failed(job: _Deploy, status: str, causes: Sequence[str]) -> DeployError:
    lines = ["What failed:", *(f"  - {cause}" for cause in causes)] if causes else []
    lines.append(f"The {'update' if job.previous is not None else 'deployment'} of {job.name} "
                 f"failed; the stack is {status}.")
    step = next_step(status, job.name, job.aws.region, job.request.profile)
    lines.append(
        step or "The stack is back to how it was before. Fix the cause, then run the same "
        "command again."
    )
    return DeployError("\n".join(lines))


def app_url(outputs: Mapping[str, str], parameters: Mapping[str, str]) -> str:
    """The app's address on its load balancer; ``""`` while there is none."""
    url, domain = outputs.get("AppUrl", ""), parameters.get("AppDomainName")
    return f"https://{domain}" if url and domain else url


def reach_lines(
    access: str, outputs: Mapping[str, str], parameters: Mapping[str, str], opening: str
) -> list[str]:
    """How to open the app of a deployed stack; ``opening`` is the ``open`` command for it."""
    if access == SESSION_MANAGER:
        return [
            "To open the app, run this. It forwards a port of this machine to the app through "
            "Session Manager:",
            f"  {opening}",
        ]
    url = app_url(outputs, parameters)
    if not url:
        return []
    lines = [f"App URL: {url}"]
    if domain := parameters.get("AppDomainName"):
        balancer = outputs.get("LoadBalancerDns", outputs["AppUrl"])
        lines.append(f"  Point {domain} at {balancer} in your DNS.")
    cidr = parameters.get("AllowedIngressCidr", "")
    if parameters.get("AlbScheme") == "internet-facing":
        lines.append(f"  It is on the internet, open to {cidr}.")
    else:
        lines.append(
            f"  It is internal: open it from inside the VPC, or over a VPN or Direct Connect, "
            f"with an address in {cidr}."
        )
    return lines


def _say_how_to_reach(
    job: _Deploy, values: Mapping[str, Value], outputs: Mapping[str, str]
) -> None:
    ask = job.ask
    parameters = {key: job.effective(values, key) for key in job.template.parameters}
    opening = command("open", job.name, job.aws.region, job.request.profile)
    for line in reach_lines(job.access.way, outputs, parameters, opening):
        ask.say(line)
    if "TEST certificate" in getattr(values.get("CertificateArn"), "origin", ""):
        ask.say("  The certificate is self-signed, so the browser warns before it opens.")
    new = job.previous is None
    if parameters.get("EnableCognitoAuth") == "true" and (
        (job.previous or {}).get("EnableCognitoAuth") != "true"
    ):
        ask.say(
            f"Sign in as {parameters['CognitoAdminEmail']}: Cognito emailed a temporary password "
            "there."
        )
    if job.host_replaced:
        ask.say("If the host was replaced, it installs the app again before it can be opened.")
    # Read again: a rule may have been added meanwhile, also one for the app's own group.
    access = _source_access(job, values, _app_security_group(job))
    first = "Next: open the app and start at Connect."
    if access and access.accepts:
        if new:
            ask.say(f"{first} The source already accepts it.")
    elif access:
        ask.say(f"{first if new else 'Next:'} {access.lines[0]}")
        for line in access.lines[1:]:
            ask.say(line)
    elif new:
        ask.say(
            f"{first} The source has to accept TCP {parameters['SourceDbPort']} from the app's "
            "subnets."
        )


def _inputs(job: _Deploy, values: Mapping[str, Value]) -> dict[str, Any]:
    """The first deploy's inputs by option name, as a config file for the same stack."""
    request = job.request
    inputs: dict[str, Any] = {
        "target": job.stack.target, "stack-name": job.name, "region": job.aws.region,
        "profile": request.profile, "dsql": values["DsqlClusterArn"].value,
        "source": request.source, "vpc-id": request.vpc_id, "source-cidr": request.source_cidr,
        "source-port": request.source_port,
    }
    if job.fargate:
        inputs |= {
            "access": job.access.way, "subnets": values["ServiceSubnetIds"].value.split(","),
        }
        if job.balanced:
            inputs |= {
                "certificate": values["CertificateArn"].value, "public": request.public,
                "admin-email": request.admin_email, "domain": request.domain,
                "allow-cidr": values["AllowedIngressCidr"].value,
                "alb-subnets": values["AlbSubnetIds"].value.split(","),
            }
    else:
        inputs["subnets"] = [values["HostSubnetId"].value]
    inputs |= {"ai": request.ai, "set": dict(request.set), "tags": dict(request.tags)}
    return {key: value for key, value in inputs.items() if value}


# --- What the single EC2 host says of itself -------------------------------------------------

# What the host writes to its console (the UserData of cloudformation-ec2.yaml), and the line
# a Linux kernel starts with: a host that says nothing after it has restarted since.
_HOST_SAYS = re.compile(r"dsql-migrator-host: (ready|install failed: [A-Za-z ]+)|Linux version \d")
_HOST_FAILED = "install failed: "
_HOST_POLL_SECONDS = 10.0
_HOST_MINUTES = 12  # the installation takes 2 to 4


def _read_host(aws: Aws, host: str) -> str:
    """The last thing the host said: ``ready``, ``install failed: <step>``, ``restarted`` (it
    was ready, and has not said so since it restarted), or ``""`` for nothing."""
    answer = aws.call(
        "ec2", "get_console_output", "read the host's console", InstanceId=host, Latest=True
    )
    said = [match[1] for match in _HOST_SAYS.finditer(str(answer.get("Output") or ""))]
    last = next((line for line in reversed(said) if line), "")
    # It installs at the first boot only, so a restart changes nothing about a failed one.
    return "restarted" if last == "ready" and said[-1] != "ready" else last.strip()


def _why_the_install_failed(aws: Aws, host: str, profile: Optional[str]) -> str:
    return (
        "To read why, open a shell on the host: aws ssm start-session --target "
        f"{host} {_aws_options(aws.region, profile)}\n"
        "and run there: sudo tail -n 40 /var/log/dsql-migrator-userdata.log"
    )


def _when_the_app_does_not_start() -> str:
    return (
        "If that log ends without an error, the app itself does not start: sudo journalctl "
        "-u dsql-migrator -n 40"
    )


def _wait_for_the_host(job: _Deploy, sleep: Callable[[float], None]) -> bool:
    """Wait until a new host says on its console that the app answers. ``False`` when that is
    not known: the stack is there either way."""
    aws, ask, profile = job.aws, job.ask, job.request.profile
    ask.say("")
    ask.say(
        "The stack is there. Its host now installs the app, which takes a few minutes. Ctrl-C "
        "stops only the waiting."
    )
    said, polls, failures = "", 0, 0
    try:
        host = _resource_id(_resources_by_type(aws, job.name), "AWS::EC2::Instance")
        while not said and polls < _HOST_MINUTES * 60 / _HOST_POLL_SECONDS:
            if polls:
                sleep(_HOST_POLL_SECONDS)
            minutes, rest = divmod(polls * _HOST_POLL_SECONDS, 60)
            if minutes and minutes % 2 == 0 and not rest:
                ask.say(f"  Still installing ({minutes:.0f} minutes).")
            polls += 1
            try:
                said = _read_host(aws, host)
                failures = 0
            except DeployError as exc:
                failures += 1
                if exc.code in DENIED or failures >= _READ_FAILURES_TOLERATED:
                    raise
    except DeployError as exc:
        ask.say(
            f"{exc}\nSo it is not known when the app is ready. The host is still installing it: "
            "allow a few minutes before you connect."
        )
        return False
    except KeyboardInterrupt:
        ask.say(
            "Stopped waiting. The host goes on installing the app: allow a few minutes before "
            "you connect."
        )
        return False
    if said.startswith(_HOST_FAILED):
        raise DeployError(
            f"The stack {job.name} exists, but its host could not install the app. It stopped "
            f"at the step: {said.removeprefix(_HOST_FAILED)}.\n"
            f"{_why_the_install_failed(aws, host, profile)}\n"
            "A host installs the app at its first boot only. Fix the cause, delete the stack "
            f"with: {command('destroy', job.name, aws.region, profile)} -- then deploy again."
        )
    if not said:
        ask.say(
            f"After {_HOST_MINUTES} minutes the host has not said that the app is ready. "
            f"{_why_the_install_failed(aws, host, profile)}\n{_when_the_app_does_not_start()}"
        )
    return said == "ready"


def host_power(aws: Aws, host: str) -> str:
    """The instance's state; ``running`` where it cannot be read, so that what else is known
    of the host is still used."""
    try:
        (found,) = aws.call(
            "ec2", "describe_instances", "read the host", InstanceIds=[host]
        )["Reservations"]
        return str(found["Instances"][0]["State"]["Name"])
    except (DeployError, LookupError, ValueError):
        return "running"


def _host_lines(
    aws: Aws, name: str, profile: Optional[str], now: datetime, *, speaks: bool
) -> list[str]:
    """Whether the app runs on the host. Nothing for a host that never said, unless it
    ``speaks`` (its template has it say something) and is still new."""
    row = _resources_by_type(aws, name).get("AWS::EC2::Instance", {})
    host = str(row.get("PhysicalResourceId") or "")
    if not host:
        return []
    power = host_power(aws, host)
    if power in ("stopping", "stopped"):  # its console still holds what it said before
        return [
            f"App: NOT running. The host {host} is {power}. To start it: aws ec2 start-instances "
            f"--instance-ids {host} {_aws_options(aws.region, profile)}"
        ]
    if power in ("shutting-down", "terminated"):
        return [
            f"App: gone. The host {host} is {power}. Delete the stack with: "
            f"{command('destroy', name, aws.region, profile)} -- then deploy again."
        ]
    said = _read_host(aws, host)
    if said == "ready":
        return ["App: ready. It answered after the host's last start."]
    if said == "restarted":
        return ["App: starting. The host restarted, and the app has not answered since."]
    if said:
        return [
            f"App: NOT installed. The host stopped at the step: {said.removeprefix(_HOST_FAILED)}.",
            _why_the_install_failed(aws, host, profile),
            "A host installs the app at its first boot only: fix the cause, then deploy a new "
            "stack.",
        ]
    made = row.get("LastUpdatedTimestamp")
    if speaks and row.get("ResourceStatus") in ("CREATE_IN_PROGRESS", "CREATE_COMPLETE") and (
        isinstance(made, datetime) and now - made < timedelta(minutes=_HOST_MINUTES)
    ):
        return ["App: the host is still installing it. That takes a few minutes."]
    return []


# --- status ----------------------------------------------------------------------------------


def _service_lines(aws: Aws, name: str, profile: Optional[str]) -> list[str]:
    """Whether the app's task runs and is healthy, by the load balancer's check or, without one,
    by its own; else why not."""
    rows = _resources_by_type(aws, name)
    service = _resource_id(rows, "AWS::ECS::Service")
    if service.count("/") != 2:  # not made yet, or gone with a failed create
        return []
    found = aws.call(
        "ecs", "describe_services", "read the app's service",
        cluster=service.split("/")[1], services=[service],
    ).get("services")
    if not found:
        return []
    running, desired = int(found[0].get("runningCount", 0)), int(found[0].get("desiredCount", 0))
    count = f"{running} of {desired} task{'' if desired == 1 else 's'}"
    health = ""
    if not running:
        lines = [f"App: NOT running ({count})."]
    else:
        group = _resource_id(rows, "AWS::ElasticLoadBalancingV2::TargetGroup")
        health = _target_health(aws, group) if group else _task_health(aws, service)
        seen = "the load balancer sees it healthy" if group else "it answers its health check"
        lines = [
            f"App: running ({count}), and {seen}."
            if health == "healthy"
            else f"App: running ({count}). {health}"
        ]
    try:
        stops = _why_tasks_stopped(aws, service)
    except DeployError:
        stops = []
        if not running:
            lines.append("  Why its last task stopped could not be read from ECS.")
    if stops and (health != "healthy" or len(stops) > 1):
        often = f" ({len(stops)} stopped in about the last hour)" if len(stops) > 1 else ""
        lines.append(f"  Its last task that failed{often}: {stops[-1].why}")
    group = _resource_id(rows, "AWS::Logs::LogGroup")
    if group:
        lines.append(f"Log: {_tail_log(aws, group, '1h', profile)}")
    return lines


def _target_health(aws: Aws, group: str) -> str:
    """``healthy``, or a sentence on what the load balancer sees."""
    try:
        rows = aws.call(
            "elbv2", "describe_target_health", "read the load balancer's health checks",
            TargetGroupArn=group,
        ).get("TargetHealthDescriptions") or []
    except DeployError:
        return "Whether the load balancer sees it healthy could not be read."
    seen = [row.get("TargetHealth") or {} for row in rows]
    if any(health.get("State") == "healthy" for health in seen):
        return "healthy"
    # A task that is being replaced leaves the load balancer as "draining".
    seen = [health for health in seen if health.get("State") != "draining"]
    if not seen:
        return "The load balancer has no task to send requests to yet."
    why = seen[0].get("Description") or seen[0].get("Reason")
    return (
        f"The load balancer does not see it healthy: {seen[0].get('State')}"
        f"{f' ({why})' if why else ''}."
    )


class AppTask(NamedTuple):
    """A task of the app's service that runs or starts."""

    task_id: str
    runtime_id: str  # of the app's container; "" until that runs
    agent: str  # the state of Session Manager's agent in it, RUNNING when it can be used
    health: str  # HEALTHY, UNHEALTHY or UNKNOWN
    created: Optional[datetime] = None


_APP_CONTAINER = "app"  # its name in cloudformation.yaml


def app_task(aws: Aws, service: str) -> Optional[AppTask]:
    """The task of the ECS service (an ARN) that runs the app, the newest one where a deployment
    has two; ``None`` when there is none."""
    doing = "read the app's task"
    cluster = service.split("/")[1]
    arns = aws.call(
        "ecs", "list_tasks", doing, cluster=cluster, serviceName=service, desiredStatus="RUNNING"
    ).get("taskArns")
    tasks = arns and aws.call(
        "ecs", "describe_tasks", doing, cluster=cluster, tasks=arns
    ).get("tasks")
    found = []
    for task in tasks or ():
        containers = [c for c in task.get("containers") or () if c.get("name") == _APP_CONTAINER]
        container = containers[0] if containers else {}
        agents = [
            str(a.get("lastStatus")) for a in container.get("managedAgents") or ()
            if a.get("name") == "ExecuteCommandAgent"
        ]
        runs = container.get("lastStatus") == "RUNNING"
        found.append((
            runs, str(task.get("createdAt") or ""),
            AppTask(
                str(task["taskArn"]).rpartition("/")[2],
                str(container.get("runtimeId") or "") if runs else "",
                agents[0] if agents else "", str(container.get("healthStatus") or "UNKNOWN"),
                task.get("createdAt"),
            ),
        ))
    return max(found)[2] if found else None


def _task_health(aws: Aws, service: str) -> str:
    """``healthy``, or a sentence on what the task's own health check says."""
    try:
        task = app_task(aws, service)
    except DeployError:
        return "Whether it answers its health check could not be read."
    if task and task.health == "HEALTHY":
        return "healthy"
    if task and task.health == "UNHEALTHY":
        return "It does not answer its health check, so ECS replaces it."
    return "It has not answered its health check yet: it is starting."


def app_lines(
    aws: Aws, name: str, app: AppStack, parameters: Mapping[str, str], profile: Optional[str],
    now: datetime,
) -> list[str]:
    """Whether the app of a deployed stack runs, and why not."""
    if app.target == FARGATE:
        return _service_lines(aws, name, profile)
    speaks = "AssignPublicIp" in parameters  # both came with the same version
    return _host_lines(aws, name, profile, now, speaks=speaks)


def status(
    *, session: Any, ask: Operator, stack_name: Optional[str], region: Optional[str],
    profile: Optional[str] = None,
    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> None:
    """The app stack's state, whether the app runs, its version and its address."""
    aws = Aws(session, session_region(region, session))
    name, stack = find_app(aws, stack_name, "status", ask, profile)
    state = str(stack.get("StackStatus"))
    app = identify(stack)
    ask.say(f"Stack: {name} in {aws.region}{f' ({app.label})' if app else ''}")
    reason = stack.get("StackStatusReason")
    ask.say(f"State: {state}{f' ({reason})' if reason else ''}")
    if app is None:
        ask.say("It has a change set that was never applied, and no resources.")
        return
    parameters = stack_parameters(stack)
    if app.target == FARGATE:
        ask.say(f"Image: {parameters.get('ContainerImageUri')}")
    elif parameters.get("SourceMode") == "s3":
        ask.say(f"App source: {parameters.get('SourceS3Uri')} (as of the host's first boot)")
    else:
        ask.say(
            f"App source: {parameters.get('SourceRepoUrl')} {parameters.get('SourceRepoRef')} "
            "(as of the host's first boot)"
        )
    try:
        for line in app_lines(aws, name, app, parameters, profile, now()):
            ask.say(line)
    except DeployError as exc:  # the stack's own state is known
        ask.say(f"App: whether it runs is not known. {exc}")
    step = next_step(state, name, aws.region, profile)
    if step:
        ask.say(step)
        return
    opening = command("open", name, aws.region, profile)
    for line in reach_lines(access_of(app, parameters), stack_outputs(stack), parameters, opening):
        ask.say(line)


# --- destroy ---------------------------------------------------------------------------------


def destroy(
    *, session: Any, ask: Operator, stack_name: Optional[str], region: Optional[str],
    profile: Optional[str] = None, yes: bool = False,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Delete the app stack, and nothing else, after showing what goes and what stays."""
    if not (ask.interactive or yes):
        raise UsageError(
            "There is no terminal to confirm on. Add --yes to delete without asking."
        )
    aws = Aws(session, session_region(region, session))
    name = stack_name or APP_STACKS[FARGATE].default_name
    account = _caller_account(aws)
    stack = describe_stack(aws, name)
    if stack is None:
        raise _no_stack(name, aws.region, _app_stacks(aws), "destroy", profile)
    state = str(stack.get("StackStatus"))
    aws_tail = f"--stack-name {name} --region {aws.region}" + (
        f" --profile {profile}" if profile else ""
    )
    if state == "REVIEW_IN_PROGRESS":
        raise DeployError(
            f"The stack {name} is only a change set that was never applied: it has no resources, "
            "so there is nothing to destroy. A deploy under this name uses the entry again; to "
            f"remove it: aws cloudformation delete-stack {aws_tail}"
        )
    app = identify(stack)
    if app is None:
        raise _not_ours(name)
    if state.endswith("_IN_PROGRESS"):
        raise DeployError(
            f"The stack {name} is {state}. {next_step(state, name, aws.region, profile)}"
        )
    if stack.get("EnableTerminationProtection"):
        raise DeployError(
            f"The stack {name} has termination protection on, which this command does not turn "
            "off. If it is really to be deleted, turn it off in CloudFormation first."
        )
    cdc = [
        f"{row['StackName']} ({row.get('StackStatus')})"
        for row in aws.pages(
            "cloudformation", "list_stacks",
            "list the region's stacks, to see that no CDC infrastructure is left",
            "StackSummaries",
        )
        if str(row.get("StackName")).startswith(_CDC_PREFIXES)
        and row.get("StackStatus") != "DELETE_COMPLETE"
    ]
    if cdc:
        exists = f"CDC infrastructure still exists in {aws.region}: {', '.join(cdc)}."
        if state == "ROLLBACK_COMPLETE":  # it never ran, so another app's CDC is what is left
            raise DeployError(
                f"{exists} It is not this stack's: {name} was rolled back and has no app. It may "
                "belong to another app stack that is still migrating, so leave it alone. To "
                f"delete only {name}: aws cloudformation delete-stack {aws_tail}"
            )
        raise DeployError(
            f"{exists} It bills by the hour, and the app that created it is what deletes it. If "
            "that is another app stack that is still migrating, wait until it is done. Then open "
            "that app, go to Start over (at the bottom of the sidebar) and choose Delete all CDC "
            "infrastructure; then run this command again."
        )
    resources = [
        row
        for row in aws.pages(
            "cloudformation", "list_stack_resources", "list the stack's resources",
            "StackResourceSummaries", StackName=name,
        )
        if row.get("ResourceStatus") != "DELETE_COMPLETE"
    ]
    volumes = [r for r in resources if r.get("LogicalResourceId") == "StateVolume"]
    ask.say(f"Deleting the {app.label} {name} in {aws.region}, account {account}.")
    ask.say(f"Deleted ({len(resources) - len(volumes)} resources):")
    for row in resources:
        if row not in volumes:
            ask.say(f"  - {row.get('LogicalResourceId')} ({row.get('ResourceType')})")
    ask.say("Kept:")
    for row in volumes:
        ask.say(
            f"  - the state volume {row.get('PhysicalResourceId')} (it bills until you delete it)"
        )
    for line in _kept_buckets(aws, account):
        ask.say(f"  - {line}")
    certificate = stack_parameters(stack).get("CertificateArn")
    if certificate:
        ask.say(f"  - the certificate {certificate}")
    ask.say("  - the Aurora DSQL cluster and all data in it, and the source database")
    # The Full Load makes the slot, so the check for CDC infrastructure above misses it.
    ask.say(
        "  - on a PostgreSQL source, the replication slot of a Full load + CDC run that Start "
        "over did not drop (it keeps WAL there; while the app is up, Start over offers to "
        "drop it)"
    )
    ends = _running_job(aws, account, name) if app.target == FARGATE else None
    for line in _what_ends(ends, "This deletes the app", retry=False):
        ask.say(line)
    if ends and ends.known and yes:
        raise DeployError(f"{_STOPPED_FOR_A_JOB} Nothing was deleted. {_WAIT_OR_DECIDE}")
    if not yes and ask.type_name(f"Type the stack name ({name}) to delete it:") != name:
        raise Declined("Declined: nothing was deleted.")
    _delete(aws, name, str(stack["StackId"]), ask, profile, sleep)


def _delete(
    aws: Aws, name: str, stack_id: str, ask: Operator, profile: Optional[str],
    sleep: Callable[[float], None],
) -> None:
    """Delete the stack and wait until it is gone."""
    seen: set[str] = set()
    _events(aws, stack_id, seen)
    unknown = (
        "It is not known whether the delete started: "
        f"{command('status', name, aws.region, profile)}"
    )
    try:
        aws.call(
            "cloudformation", "delete_stack", f"delete the stack {name}", StackName=stack_id
        )
    except DeployError as exc:
        if exc.code:  # AWS answered no: nothing is deleted
            raise
        raise DeployError(f"{exc} {unknown}") from exc
    except KeyboardInterrupt:
        raise DeployError(f"Stopped. {unknown}") from None
    final, events = follow(
        aws, name, stack_id, seen, ask, profile=profile, sleep=sleep
    )
    if final != "DELETE_COMPLETE":
        causes = "\n".join(f"  - {cause}" for cause in root_causes(events, stack_id))
        raise DeployError(
            f"What failed:\n{causes}\nThe stack {name} is {final}. Fix the cause, then run: "
            f"{command('destroy', name, aws.region, profile)}"
        )
    ask.say(f"Done: {name} is deleted.")


def _kept_buckets(aws: Aws, account: str) -> list[str]:
    """The tool's managed bucket, under whichever of its names this account has."""
    kept = []
    for name in (
        regional_plugin_bucket_name(account, aws.region),
        earlier_plugin_bucket_name(account, aws.region),
    ):
        try:
            OwnedBucket(aws.client("s3"), name, account).head()
        except Exception:  # noqa: BLE001 - absent, or not this account's: not kept by us
            continue
        kept.append(f"the S3 bucket {name} (saved sessions, CDC plugins, templates)")
    return kept


__all__ = [
    "APP_STACKS",
    "Aws",
    "CredentialsError",
    "Declined",
    "DeployError",
    "DeployRequest",
    "DeployResult",
    "EC2",
    "FARGATE",
    "LOAD_BALANCER",
    "Operator",
    "SESSION_MANAGER",
    "UsageError",
    "deploy",
    "destroy",
    "set_aliases",
    "status",
]
