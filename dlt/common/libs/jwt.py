from dlt.common.exceptions import MissingDependencyException

try:
    import jwt as jwt
    from jwt.algorithms import has_crypto
except ImportError:
    raise MissingDependencyException("GitHub App authentication", ["dlt[github]"]) from None

if not has_crypto:
    raise MissingDependencyException("GitHub App authentication", ["dlt[github]"])
