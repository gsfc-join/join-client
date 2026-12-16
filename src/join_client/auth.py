"""NASA Earthdata login, for sources that need it (e.g. VIIRS)."""

import earthaccess


def earthdata_token() -> str:
    """Log in to NASA Earthdata and get a bearer token.

    `submit` calls this for you when a source needs a token and you didn't
    pass one. It logs in with `earthaccess`, which uses EARTHDATA_USERNAME and
    EARTHDATA_PASSWORD, then a `~/.netrc` entry, then asks interactively.
    Tokens expire, so get a fresh one per session rather than storing it.

    Returns:
        The token.

    Raises:
        RuntimeError: If the login fails.
    """
    auth = earthaccess.login()
    if not auth or not getattr(auth, "authenticated", False):
        raise RuntimeError("Earthdata login failed; check your Earthdata credentials")
    return auth.token["access_token"]
