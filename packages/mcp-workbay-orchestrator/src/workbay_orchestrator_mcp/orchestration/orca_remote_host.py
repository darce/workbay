"""Pure admission guards for running Orca against a paired remote VM host.

Every guard takes plain observations (strings, booleans, byte counts) that a
caller such as ``workbay doctor`` or ``workbay bootstrap`` has already
gathered, and returns a frozen, typed decision. Nothing here performs I/O, so
each refusal is decided by the same code in tests and in production.

The guards fail closed: an observation that cannot prove the safe case is
refused with a typed reason rather than admitted [SECD-05].

* ``validate_paired_host_target`` - SSH as the dedicated gate user only, never
  a cloud-default or privileged account, and never through a host name that
  collides with an Orca environment name.
* ``validate_clone_destination`` - an Orca setup clone never lands in, above
  or below the operator checkout root or the agent sandbox roots, and the only
  way to obtain the ``orca project`` argv is through this check.
* ``resolve_remote_first_placement`` - ``remote_only`` never resolves to local
  execution; unknown, ambiguous and local environments are refused.
* ``validate_single_writer_handoff`` - exactly one identified host writes the
  handoff database [DATA-14].
* ``evaluate_disk_headroom_preflight`` - fan-out stops below the VM disk floor
  and while ``/tmp`` scratch is over budget [RES-07].
"""

from __future__ import annotations

import posixpath
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Final

__all__ = [
    "DISK_FLOOR_BYTES",
    "GATE_USER",
    "PRIVILEGED_SSH_USERS",
    "PROTECTED_CLONE_ROOT_NAMES",
    "TMP_SCRATCH_BUDGET_BYTES",
    "CloneSetupDecision",
    "DiskHeadroomDecision",
    "HandoffWriterDecision",
    "HostTargetDecision",
    "OrcaCloneSetupPlan",
    "PlacementDecision",
    "evaluate_disk_headroom_preflight",
    "resolve_remote_first_placement",
    "validate_clone_destination",
    "validate_paired_host_target",
    "validate_single_writer_handoff",
]

_GIB: Final = 1024**3

GATE_USER: Final = "gate"
# Cloud images and distributions ship these accounts with sudo or as root.
PRIVILEGED_SSH_USERS: Final = frozenset(
    {
        "admin",
        "azureuser",
        "centos",
        "cloud-user",
        "core",
        "debian",
        "ec2-user",
        "fedora",
        "opc",
        "root",
        "ubuntu",
    }
)
# Relative to the remote home: the operator checkout root and the agent
# sandbox roots. Callers may add roots; they can never remove these.
PROTECTED_CLONE_ROOT_NAMES: Final = ("src", "workbay-sandbox", "grok-sandbox")
DISK_FLOOR_BYTES: Final = 24 * _GIB
TMP_SCRATCH_BUDGET_BYTES: Final = 8 * _GIB

PLACEMENT_MODES: Final = frozenset({"remote_only", "remote_first"})
ENVIRONMENT_KINDS: Final = frozenset({"remote", "local"})
HOST_ROLES: Final = frozenset({"handoff_authority", "paired_runtime"})

# Refusal reasons. Each is a stable token callers may match on.
SSH_HOST_MALFORMED: Final = "ssh_host_malformed"
SSH_USER_UNRESOLVED: Final = "ssh_user_unresolved"
SSH_USER_CONFLICT: Final = "ssh_user_conflict"
SSH_USER_MALFORMED: Final = "ssh_user_malformed"
PRIVILEGED_SSH_USER_FORBIDDEN: Final = "privileged_ssh_user_forbidden"
GATE_USER_REQUIRED: Final = "gate_user_required"
AMBIGUOUS_HOST_NAME_COLLISION: Final = "ambiguous_host_name_collision"
PAIRED_ENVIRONMENTS_INVALID: Final = "paired_environments_invalid"
REMOTE_HOME_MALFORMED: Final = "remote_home_malformed"
CLONE_DESTINATION_MALFORMED: Final = "clone_destination_malformed"
CLONE_DESTINATION_PROTECTED: Final = "clone_destination_overlaps_protected_root"
PROTECTED_ROOTS_INVALID: Final = "protected_roots_invalid"
ENVIRONMENT_MALFORMED: Final = "environment_malformed"
ORCA_BIN_MALFORMED: Final = "orca_bin_malformed"
PLACEMENT_MODE_INVALID: Final = "placement_mode_invalid"
ENVIRONMENTS_INVALID: Final = "environments_invalid"
PLACEMENT_UNKNOWN_ENVIRONMENT: Final = "placement_unknown_environment"
PLACEMENT_AMBIGUOUS_ENVIRONMENT: Final = "placement_ambiguous_environment"
PLACEMENT_LOCAL_ENVIRONMENT_FORBIDDEN: Final = "placement_local_environment_forbidden"
PLACEMENT_NO_REMOTE_ENVIRONMENT: Final = "placement_no_remote_environment"
HANDOFF_HOST_ROLE_INVALID: Final = "handoff_host_role_invalid"
HANDOFF_OBSERVATION_INVALID: Final = "handoff_observation_invalid"
HANDOFF_AUTHORITY_UNIDENTIFIED: Final = "handoff_authority_unidentified"
DUAL_HANDOFF_WRITER_FORBIDDEN: Final = "dual_handoff_writer_forbidden"
DISK_OBSERVATION_INVALID: Final = "disk_observation_invalid"
VM_DISK_BELOW_FLOOR: Final = "vm_disk_below_floor"
TMP_SCRATCH_BLOAT: Final = "tmp_scratch_bloat"

_USER_RE: Final = re.compile(r"[a-z_][a-z0-9_-]{0,31}")
_SITE_GATE_RE: Final = re.compile(r"[a-z][a-z0-9-]{0,24}-gate")
_HOST_LABEL_RE: Final = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
_IPV4_RE: Final = re.compile(
    r"(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])(?:\.(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])){3}"
)
_TOKEN_RE: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}")
_HOST_ID_RE: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")
_BARE_BIN_RE: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]{0,63}")
_PATH_UNSAFE_RE: Final = re.compile(r"[\x00-\x1f\x7f]")


# --- decisions ---------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class HostTargetDecision:
    admitted: bool
    reason: str | None
    detail: str
    ssh_user: str | None = None
    ssh_host: str | None = None


@dataclass(frozen=True, slots=True)
class OrcaCloneSetupPlan:
    """argv for ``orca project setup-clone`` then ``setup-update``, run in ``cwd``."""

    setup_clone_argv: tuple[str, ...]
    setup_update_argv: tuple[str, ...]
    cwd: str


@dataclass(frozen=True, slots=True)
class CloneSetupDecision:
    admitted: bool
    reason: str | None
    detail: str
    plan: OrcaCloneSetupPlan | None = None


@dataclass(frozen=True, slots=True)
class PlacementDecision:
    admitted: bool
    reason: str | None
    detail: str
    placement: str | None = None
    environment: str | None = None


@dataclass(frozen=True, slots=True)
class HandoffWriterDecision:
    admitted: bool
    reason: str | None
    detail: str
    may_write_handoff_db: bool = False


@dataclass(frozen=True, slots=True)
class DiskHeadroomDecision:
    """``admitted`` is the single fan-out predicate.

    ``reclaim_hold`` reports a ``/tmp`` scratch overrun. With the default
    ``fail_on_tmp_bloat=True`` it also refuses admission, so a caller that
    checks only ``admitted`` cannot fan out through the hold [RES-07].
    """

    admitted: bool
    reason: str | None
    detail: str
    reclaim_hold: bool = False
    warnings: tuple[str, ...] = ()


# --- shared validation -------------------------------------------------------


def _is_str(value: object) -> bool:
    return isinstance(value, str)


def _is_ip_literal(host: str) -> bool:
    return bool(_IPV4_RE.fullmatch(host)) or (":" in host)


def _valid_host(host: str) -> bool:
    if _IPV4_RE.fullmatch(host):
        return True
    if len(host) > 253:
        return False
    return all(_HOST_LABEL_RE.fullmatch(label) for label in host.split("."))


def _string_items(values: object) -> tuple[str, ...] | None:
    """A tuple of the strings in ``values``; None unless a non-string iterable of strings."""
    if values is None or isinstance(values, (str, bytes, bytearray, Mapping)):
        return None
    if not isinstance(values, Iterable):
        return None
    try:
        items = tuple(values)
    except TypeError:
        return None
    if not all(isinstance(item, str) for item in items):
        return None
    return items


def _clean_abs_path(path: object) -> str | None:
    """``path`` when it is an absolute, already-normalised POSIX path; else None."""
    if not _is_str(path) or not path or _PATH_UNSAFE_RE.search(path):
        return None
    if not path.startswith("/") or path.startswith("//"):
        return None
    if posixpath.normpath(path) != path:
        return None
    return path


def _within(path: str, root: str) -> bool:
    return path == root or path.startswith(root.rstrip("/") + "/")


def _valid_orca_bin(orca_bin: object) -> bool:
    if not _is_str(orca_bin):
        return False
    if orca_bin.startswith("/"):
        return _clean_abs_path(orca_bin) is not None and orca_bin != "/"
    return bool(_BARE_BIN_RE.fullmatch(orca_bin))


# --- SSH target --------------------------------------------------------------


def _host_refusal(reason: str, detail: str, **kwargs: str | None) -> HostTargetDecision:
    return HostTargetDecision(admitted=False, reason=reason, detail=detail, **kwargs)


def _collides(host: str, environment: str) -> bool:
    """Exact (case-insensitive) match, or a short host name matching an environment.

    IP literals compare whole, so two addresses sharing a first octet never
    collide; host names also compare their first label, so ``llvm02`` and
    ``llvm02.example.net`` name the same thing.
    """
    host_l, env_l = host.lower(), environment.lower()
    if host_l == env_l:
        return True
    if _is_ip_literal(host_l) or _is_ip_literal(env_l):
        return False
    return host_l.split(".", 1)[0] == env_l.split(".", 1)[0]


def validate_paired_host_target(
    *,
    ssh_target: str,
    resolved_user: str | None,
    paired_environments: Iterable[str],
) -> HostTargetDecision:
    """Admit an SSH target only as the gate user on an unambiguous host name.

    ``ssh_target`` is ``[user@]host`` as configured; ``resolved_user`` is the
    user the SSH client resolves for it (``ssh -G``). The two must agree when
    both are present, and at least one must be present.
    """
    environments = _string_items(paired_environments)
    if environments is None:
        return _host_refusal(PAIRED_ENVIRONMENTS_INVALID, "paired_environments must be an iterable of names")
    if not _is_str(ssh_target) or not ssh_target or ssh_target.count("@") > 1:
        return _host_refusal(SSH_HOST_MALFORMED, "ssh target must be [user@]host")
    explicit_user, _, host = ssh_target.rpartition("@")
    if not host or not _valid_host(host):
        return _host_refusal(SSH_HOST_MALFORMED, f"host {host!r} is not a host name or IPv4 literal")
    if "@" in ssh_target and not explicit_user:
        return _host_refusal(SSH_USER_MALFORMED, "ssh target has an empty user", ssh_host=host)
    if resolved_user is not None and not _is_str(resolved_user):
        return _host_refusal(SSH_USER_MALFORMED, "resolved user must be a string", ssh_host=host)
    users = {user for user in (explicit_user or None, resolved_user or None) if user is not None}
    if not users:
        return _host_refusal(SSH_USER_UNRESOLVED, "no SSH user configured or resolved", ssh_host=host)
    if len(users) > 1:
        return _host_refusal(
            SSH_USER_CONFLICT,
            f"target user {explicit_user!r} differs from resolved user {resolved_user!r}",
            ssh_host=host,
        )
    (user,) = users
    if not _USER_RE.fullmatch(user):
        return _host_refusal(SSH_USER_MALFORMED, f"user {user!r} is not a POSIX login name", ssh_host=host)
    if user in PRIVILEGED_SSH_USERS:
        return _host_refusal(
            PRIVILEGED_SSH_USER_FORBIDDEN,
            f"{user!r} is a privileged or cloud-default account",
            ssh_user=user,
            ssh_host=host,
        )
    if user != GATE_USER and not _SITE_GATE_RE.fullmatch(user):
        return _host_refusal(
            GATE_USER_REQUIRED,
            f"{user!r} is not the gate user ({GATE_USER!r} or '<site>-gate')",
            ssh_user=user,
            ssh_host=host,
        )
    collisions = sorted(env for env in environments if _collides(host, env))
    if collisions:
        return _host_refusal(
            AMBIGUOUS_HOST_NAME_COLLISION,
            f"host {host!r} collides with paired environment(s) {collisions}",
            ssh_user=user,
            ssh_host=host,
        )
    return HostTargetDecision(
        admitted=True, reason=None, detail="gate user on an unambiguous host", ssh_user=user, ssh_host=host
    )


# --- clone destination ---------------------------------------------------------


def _clone_refusal(reason: str, detail: str) -> CloneSetupDecision:
    return CloneSetupDecision(admitted=False, reason=reason, detail=detail)


def _plan_orca_clone_setup(*, destination: str, environment: str | None, orca_bin: str) -> OrcaCloneSetupPlan:
    """Build the argv. Private: ``validate_clone_destination`` is its only caller.

    It re-checks its inputs so a future caller cannot turn it into an argv
    builder for unvalidated values.
    """
    if _clean_abs_path(destination) is None:
        raise ValueError(CLONE_DESTINATION_MALFORMED)
    if environment is not None and not (_is_str(environment) and _TOKEN_RE.fullmatch(environment)):
        raise ValueError(ENVIRONMENT_MALFORMED)
    if not _valid_orca_bin(orca_bin):
        raise ValueError(ORCA_BIN_MALFORMED)
    env_args: tuple[str, ...] = ("--environment", environment) if environment is not None else ()
    return OrcaCloneSetupPlan(
        setup_clone_argv=(orca_bin, "project", "setup-clone", "--destination", destination, *env_args),
        setup_update_argv=(orca_bin, "project", "setup-update", "--setup", "run", *env_args),
        cwd=destination,
    )


def validate_clone_destination(
    *,
    destination: str,
    remote_home: str,
    environment: str | None = None,
    orca_bin: str = "orca",
    extra_protected_roots: Iterable[str] = (),
) -> CloneSetupDecision:
    """Admit an Orca clone destination that overlaps no protected root.

    ``remote_home`` is the gate user's home on the VM, supplied by the caller.
    A destination equal to, inside, or above ``<home>/src``,
    ``<home>/workbay-sandbox``, ``<home>/grok-sandbox`` or any extra root is
    refused. Extra roots may be absolute or relative to ``remote_home``.
    """
    home = _clean_abs_path(remote_home)
    if home is None or home == "/":
        return _clone_refusal(REMOTE_HOME_MALFORMED, "remote home must be an absolute normalised path below /")
    dest = _clean_abs_path(destination)
    if dest is None:
        return _clone_refusal(CLONE_DESTINATION_MALFORMED, "destination must be an absolute normalised path")
    if environment is not None and not (_is_str(environment) and _TOKEN_RE.fullmatch(environment)):
        return _clone_refusal(ENVIRONMENT_MALFORMED, f"environment {environment!r} is not a plain token")
    if not _valid_orca_bin(orca_bin):
        return _clone_refusal(ORCA_BIN_MALFORMED, "orca_bin must be a bare command name or an absolute path")
    extras = _string_items(extra_protected_roots)
    if extras is None:
        return _clone_refusal(PROTECTED_ROOTS_INVALID, "extra_protected_roots must be an iterable of paths")
    roots = [posixpath.join(home, name) for name in PROTECTED_CLONE_ROOT_NAMES]
    for extra in extras:
        root = extra if extra.startswith("/") else posixpath.join(home, extra)
        if _clean_abs_path(root) is None or root == "/" or not extra:
            return _clone_refusal(PROTECTED_ROOTS_INVALID, f"extra protected root {extra!r} is malformed")
        roots.append(root)
    for root in roots:
        if _within(dest, root) or _within(root, dest):
            return _clone_refusal(CLONE_DESTINATION_PROTECTED, f"destination {dest!r} overlaps protected root {root!r}")
    plan = _plan_orca_clone_setup(destination=dest, environment=environment, orca_bin=orca_bin)
    return CloneSetupDecision(admitted=True, reason=None, detail="destination clear of protected roots", plan=plan)


# --- placement ---------------------------------------------------------------


def _placement_refusal(reason: str, detail: str) -> PlacementDecision:
    return PlacementDecision(admitted=False, reason=reason, detail=detail)


def resolve_remote_first_placement(
    *,
    mode: str,
    environments: Mapping[str, str],
    requested_environment: str | None = None,
) -> PlacementDecision:
    """Resolve where a run executes; ``remote_only`` never resolves to local.

    ``environments`` maps each known Orca environment name to its kind
    (``remote`` or ``local``). A requested environment must name exactly one
    remote environment (names compare case-insensitively). Without a request,
    exactly one remote environment resolves; several are ambiguous. Only
    ``remote_first`` with no remote environment at all and no request falls
    back to local execution.
    """
    if not _is_str(mode) or mode not in PLACEMENT_MODES:
        return _placement_refusal(PLACEMENT_MODE_INVALID, f"mode {mode!r} is not one of {sorted(PLACEMENT_MODES)}")
    if not isinstance(environments, Mapping):
        return _placement_refusal(ENVIRONMENTS_INVALID, "environments must map names to kinds")
    for name, kind in environments.items():
        if not (_is_str(name) and _TOKEN_RE.fullmatch(name)) or kind not in ENVIRONMENT_KINDS:
            return _placement_refusal(ENVIRONMENTS_INVALID, f"environment {name!r} has malformed name or kind {kind!r}")
    if requested_environment is not None:
        if not (_is_str(requested_environment) and _TOKEN_RE.fullmatch(requested_environment)):
            return _placement_refusal(
                ENVIRONMENT_MALFORMED, f"environment {requested_environment!r} is not a plain token"
            )
        wanted = requested_environment.lower()
        matches = [(name, kind) for name, kind in environments.items() if name.lower() == wanted]
        if not matches:
            return _placement_refusal(PLACEMENT_UNKNOWN_ENVIRONMENT, f"no environment named {requested_environment!r}")
        if len(matches) > 1:
            return _placement_refusal(
                PLACEMENT_AMBIGUOUS_ENVIRONMENT, f"{requested_environment!r} matches {sorted(n for n, _ in matches)}"
            )
        ((name, kind),) = matches
        if kind != "remote":
            return _placement_refusal(PLACEMENT_LOCAL_ENVIRONMENT_FORBIDDEN, f"environment {name!r} is local")
        return PlacementDecision(
            admitted=True, reason=None, detail="requested remote environment", placement="remote", environment=name
        )
    remotes = sorted(name for name, kind in environments.items() if kind == "remote")
    if len(remotes) > 1:
        return _placement_refusal(PLACEMENT_AMBIGUOUS_ENVIRONMENT, f"several remote environments {remotes}; name one")
    if len(remotes) == 1:
        return PlacementDecision(
            admitted=True, reason=None, detail="only remote environment", placement="remote", environment=remotes[0]
        )
    if mode == "remote_only":
        return _placement_refusal(PLACEMENT_NO_REMOTE_ENVIRONMENT, "remote_only and no remote environment is known")
    return PlacementDecision(
        admitted=True, reason=None, detail="remote_first fell back: no remote environment", placement="local"
    )


# --- handoff single writer -----------------------------------------------------


def _handoff_refusal(reason: str, detail: str) -> HandoffWriterDecision:
    return HandoffWriterDecision(admitted=False, reason=reason, detail=detail)


def validate_single_writer_handoff(
    *,
    host_role: str,
    writable_handoff_db: bool,
    host_id: str | None = None,
    authority_host_id: str | None = None,
) -> HandoffWriterDecision:
    """Exactly one identified host may write the handoff database [DATA-14].

    A ``paired_runtime`` host never writes it. A ``handoff_authority`` host
    with a writable database must prove it is the authority: ``host_id`` and
    ``authority_host_id`` are both required and must match. Supplying only one
    id, or two ids that differ, is refused for either role.
    """
    if not _is_str(host_role) or host_role not in HOST_ROLES:
        return _handoff_refusal(
            HANDOFF_HOST_ROLE_INVALID, f"host role {host_role!r} is not one of {sorted(HOST_ROLES)}"
        )
    if type(writable_handoff_db) is not bool:
        return _handoff_refusal(HANDOFF_OBSERVATION_INVALID, "writable_handoff_db must be a bool")
    ids = (host_id, authority_host_id)
    for value in ids:
        if value is None or value == "":
            continue
        if not (_is_str(value) and _HOST_ID_RE.fullmatch(value)):
            return _handoff_refusal(HANDOFF_OBSERVATION_INVALID, f"host id {value!r} is malformed")
    present = [value for value in ids if value]
    if len(present) == 1:
        return _handoff_refusal(
            HANDOFF_AUTHORITY_UNIDENTIFIED, "only one of host_id and authority_host_id was supplied"
        )
    identified = len(present) == 2
    if identified and host_id != authority_host_id:
        return _handoff_refusal(
            DUAL_HANDOFF_WRITER_FORBIDDEN, f"host {host_id!r} is not the handoff authority {authority_host_id!r}"
        )
    if host_role == "paired_runtime":
        if writable_handoff_db:
            return _handoff_refusal(
                DUAL_HANDOFF_WRITER_FORBIDDEN, "a paired runtime must not hold a writable handoff db"
            )
        return HandoffWriterDecision(admitted=True, reason=None, detail="paired runtime reads only")
    if writable_handoff_db and not identified:
        return _handoff_refusal(
            HANDOFF_AUTHORITY_UNIDENTIFIED,
            "a writable handoff authority must supply matching host_id and authority_host_id",
        )
    return HandoffWriterDecision(
        admitted=True,
        reason=None,
        detail="identified handoff authority" if identified else "read-only handoff authority",
        may_write_handoff_db=writable_handoff_db,
    )


# --- disk headroom -------------------------------------------------------------


def _byte_count(value: object) -> bool:
    return type(value) is int and value >= 0


def evaluate_disk_headroom_preflight(
    *,
    vm_free_bytes: int,
    tmp_scratch_bytes: int,
    floor_bytes: int = DISK_FLOOR_BYTES,
    tmp_budget_bytes: int = TMP_SCRATCH_BUDGET_BYTES,
    fail_on_tmp_bloat: bool = True,
) -> DiskHeadroomDecision:
    """Refuse fan-out below the VM disk floor or while ``/tmp`` scratch is over budget.

    ``reclaim_hold`` is set whenever scratch exceeds the budget. With
    ``fail_on_tmp_bloat`` (the default) that hold also refuses admission with
    ``tmp_scratch_bloat``; a caller that opts out gets ``admitted=True`` with
    the hold and a ``tmp_scratch_bloat`` warning instead.
    """
    observations = (vm_free_bytes, tmp_scratch_bytes, floor_bytes, tmp_budget_bytes)
    if not all(_byte_count(value) for value in observations) or type(fail_on_tmp_bloat) is not bool:
        return DiskHeadroomDecision(
            admitted=False, reason=DISK_OBSERVATION_INVALID, detail="byte counts must be non-negative ints"
        )
    reclaim_hold = tmp_scratch_bytes > tmp_budget_bytes
    warnings = (TMP_SCRATCH_BLOAT,) if reclaim_hold else ()
    if vm_free_bytes < floor_bytes:
        return DiskHeadroomDecision(
            admitted=False,
            reason=VM_DISK_BELOW_FLOOR,
            detail=f"{vm_free_bytes} bytes free is below the {floor_bytes}-byte floor",
            reclaim_hold=reclaim_hold,
            warnings=warnings,
        )
    if reclaim_hold and fail_on_tmp_bloat:
        return DiskHeadroomDecision(
            admitted=False,
            reason=TMP_SCRATCH_BLOAT,
            detail=f"/tmp scratch {tmp_scratch_bytes} bytes exceeds the {tmp_budget_bytes}-byte budget; reclaim first",
            reclaim_hold=True,
            warnings=warnings,
        )
    return DiskHeadroomDecision(
        admitted=True,
        reason=None,
        detail="headroom above floor" + ("; /tmp scratch over budget (hold not enforced)" if reclaim_hold else ""),
        reclaim_hold=reclaim_hold,
        warnings=warnings,
    )
