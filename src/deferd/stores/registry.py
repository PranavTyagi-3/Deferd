"""Resolves `store=` settings to a JobStore through the `deferd.stores` entry points.

Built-in stores register the same way third-party ones do.
"""

from importlib.metadata import entry_points

from deferd.errors import ConfigurationError
from deferd.stores.base import JobStore

ENTRY_POINT_GROUP = "deferd.stores"

# URL schemes that mean the same store as another one.
ALIASES = {"mongodb+srv": "mongodb", "rediss": "redis", "elasticsearchs": "elasticsearch"}

# The pip extra that provides each store, where its name differs from the scheme.
EXTRAS = {"mongodb": "mongo"}


def resolve_store(spec: str | JobStore, app_name: str | None = None) -> JobStore:
    """Return a store object as is. For a URL, look up its scheme in the entry-point group.

    A URL without `app_name=` gets `app_name`, so a store serves one scheduler's jobs unless
    the URL says otherwise.
    """
    if not isinstance(spec, str):
        return spec
    if app_name and "app_name=" not in spec:
        spec += ("&" if "?" in spec else "?") + f"app_name={app_name}"
    scheme = spec.split("://", 1)[0].lower()
    scheme = ALIASES.get(scheme, scheme)
    found = {ep.name: ep for ep in entry_points(group=ENTRY_POINT_GROUP)}
    if scheme not in found:
        known = ", ".join(sorted(found))
        raise ConfigurationError(f"unknown store {scheme!r}; known stores: {known}")
    try:
        store_class = found[scheme].load()
    except ImportError as e:
        extra = EXTRAS.get(scheme, scheme)
        raise ConfigurationError(
            f'the {scheme} store is not installed: pip install "deferd[{extra}]" ({e})'
        ) from e
    return store_class.from_url(spec)
