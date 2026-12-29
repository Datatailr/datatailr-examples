"""Job identity, environment isolation and opt-in sharing."""

import os
import re

ENVIRONMENTS = ("dev", "pre", "prod")


def instance_name():
    from datatailr import User

    return f"arcticdb-{User.signed_user().user_id}"


def storage_bucket(prefix, environment):
    # The platform promotes the same service image and configuration between environments.
    if environment not in ENVIRONMENTS or not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,55}[a-z0-9]", prefix):
        raise ValueError("Use a 3–57 character lowercase storage prefix and a known environment")
    return f"{prefix}-{environment}"


def live_libraries():
    names = {v.strip() for v in os.getenv("ARCTIC_LIVE_LIBRARIES", "").split(",") if v.strip()}
    if any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,93}_live", name) for name in names):
        raise ValueError("Retention is restricted to explicitly named libraries ending in _live")
    return sorted(names)


def deployment_acl(owner, readers, writers):
    from datatailr import ACL, Group, Permission

    shared = [owner, *(Group(name) for name in sorted({readers, writers} - {""}))]
    return ACL(
        {
            Permission.READ: shared,
            Permission.ACCESS: shared,
            Permission.WRITE: [owner],
            Permission.OPERATE: [owner],
            Permission.PROMOTE: [owner],
        }
    )


def has_access(name, owner, *, write=False):
    if name == owner:
        return True
    groups = {os.getenv("ARCTIC_WRITE_GROUP")}
    if not write:
        groups.add(os.getenv("ARCTIC_READ_GROUP"))
    groups -= {None, ""}
    if not groups:
        return False
    from datatailr import User

    # Resolve membership from the platform, never from request-supplied group names.
    try:
        return bool(groups.intersection(User(name).groups))
    except ValueError:
        return False
