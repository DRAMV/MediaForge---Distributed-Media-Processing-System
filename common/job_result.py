FAILURE_PREFIX = "FAILED:"


def failure_detail(error):
    return f"{FAILURE_PREFIX} {type(error).__name__}: {error}"


def is_failure(detail):
    return bool(detail) and detail.startswith(FAILURE_PREFIX)