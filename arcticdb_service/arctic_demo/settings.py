"""Derive distinct job names and storage prefixes for each template owner."""


def instance_name():
    from datatailr import User

    return f"arcticdb-{User.signed_user().user_id}"
