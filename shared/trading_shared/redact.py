import re

# Provider clients put the key in the query string. HTTP libraries then copy
# that URL into the exception text, which must not land in audit_logs.
_SECRET_PARAM = re.compile(
    r"(?i)((?:api[_-]?key|apikey|token|access_token)=)[^&\s\"']+"
)


def redact_secrets(text: str) -> str:
    """Replace query-string credentials with `***`."""
    return _SECRET_PARAM.sub(r"\1***", text)
