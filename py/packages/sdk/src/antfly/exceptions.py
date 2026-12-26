"""Exception classes for Antfly SDK."""


class AntflyException(Exception):
    """Base exception for Antfly SDK."""

    pass


class AntflyConnectionError(AntflyException):
    """Raised when connection to Antfly server fails."""

    pass


class ClientCapacityError(AntflyException):
    """Local admission refused an operation before sending its HTTP request."""

    request_sent = False

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(f"Client request admission refused: {reason}")


class AntflyAuthError(AntflyException):
    """Raised when authentication fails."""

    pass


class InferenceAPIError(AntflyException):
    """Structured error returned by the inference API."""

    def __init__(
        self,
        status_code: int,
        code: str | None,
        message: str,
        retryable: bool | None = None,
        input_index: int | None = None,
        stage: str | None = None,
        *,
        budget: str | None = None,
        required_bytes: int | None = None,
        limit_bytes: int | None = None,
    ) -> None:
        self.status_code = status_code
        self.code = code
        self.detail = message
        self.retryable = retryable
        self.input_index = input_index
        self.stage = stage
        self.budget = budget
        self.required_bytes = required_bytes
        self.limit_bytes = limit_bytes
        super().__init__(f"inference request failed ({status_code}): {message}")


class InferenceCapacityError(InferenceAPIError):
    """Temporary inference-capacity rejection with an actionable retry delay."""

    def __init__(
        self,
        code: str,
        message: str,
        reason: str,
        retry_after_ms: int,
    ) -> None:
        self.reason = reason
        self.retry_after_ms = retry_after_ms
        super().__init__(503, code, message, True)


class StorageResourceExhaustedError(AntflyException):
    """Retryable storage admission rejection with an actionable delay."""

    def __init__(
        self,
        message: str,
        retry_after_ms: int,
        retry_after_seconds: int | None = None,
    ) -> None:
        self.status_code = 429
        self.code = "storage_resource_exhausted"
        self.detail = message
        self.retryable = True
        self.retry_after_ms = retry_after_ms
        self.retry_after_seconds = retry_after_seconds
        super().__init__(f"storage resource exhausted (429): {message}")


class IndexMutationTemporarilyUnavailableError(AntflyException):
    """Retryable index mutation admission or validation failure."""

    def __init__(self, code: str, message: str, retry_after_seconds: int | None = None) -> None:
        self.status_code = 503
        self.code = code
        self.detail = message
        self.retryable = True
        self.retry_after_seconds = retry_after_seconds
        super().__init__(f"index mutation temporarily unavailable (503): {message}")


class AntflyHTTPError(AntflyException):
    """HTTP failure with a stable status code; never inferred from message text."""

    def __init__(self, status_code: int, message: str) -> None:
        self.status_code = status_code
        self.detail = message
        super().__init__(f"Request failed ({status_code}): {message}")


class BackupError(AntflyHTTPError):
    """A backup refusal or uncertain outcome. Inspect both IDs before retrying."""

    def __init__(self, status_code: int, message: str, body: dict[str, object]) -> None:
        super().__init__(status_code, message)
        self.body = body
        self.code = code if isinstance(code := body.get("code"), str) else None
        self.backup_id = logical if isinstance(logical := body.get("backup_id"), str) else None
        self.artifact_backup_id = artifact if isinstance(artifact := body.get("artifact_backup_id"), str) else None
        self.retryable = body.get("retryable") is True and self.code != "backup_outcome_ambiguous"


class AntflyNotFoundError(AntflyHTTPError):
    """A requested table, index or record does not exist (HTTP 404)."""


class AntflyResponseError(AntflyException):
    """A successful HTTP response could not establish its declared result.

    For mutations, the server may already have committed. Do not infer failure
    or replay the request from this exception.
    """

    def __init__(self, message: str, status_code: int | None = None) -> None:
        self.status_code = status_code
        self.detail = message
        super().__init__(message)
