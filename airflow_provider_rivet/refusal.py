"""The refusal every layer raises for a task the package will not start, and the errno groups a stat reads."""

from __future__ import annotations

import errno

from .codes import Code

ABSENT_ERRNOS = (errno.ENOENT, errno.ENOTDIR, errno.EBADF, errno.ELOOP)
DENIED_ERRNOS = (errno.EACCES, errno.EPERM)
SETUP_GUIDE = "https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/state.md#local-worker-setup-guide"


class PreflightRefusal(Exception):
    """A task the package refuses to start; never retried."""

    def __init__(self, code: Code, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
