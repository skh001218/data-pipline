"""The L1 fake, subscription CLI and API adapters share one response contract."""

import json
import math
import os
import subprocess
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass
from enum import StrEnum
from pathlib import Path
from tempfile import TemporaryDirectory

from .offline_adapter import (
    AdapterRequest,
    BackendError,
    DraftError,
    Failure,
    FormatError,
    RawResponse,
    ScriptedAdapter,
    ScriptedOutcome,
    validate_answer,
    run_offline,
)


class Environment(StrEnum):
    LOCAL = "local"
    CI = "ci"
    CLOUD = "cloud"


# The injected noninteractive launcher normalizes provider-specific errors to
# these synthetic exit codes. No provider command is bundled.
_CLI_ERRORS = {
    10: BackendError.LOGIN_EXPIRED,
    11: BackendError.USAGE_LIMIT,
    12: BackendError.BUDGET_EXCEEDED,
    124: BackendError.TIMEOUT,
}


@dataclass(frozen=True)
class CliAdapter:
    """Use a trusted, tool-disabled subscription launcher with JSON on stdin."""

    command: tuple[str, ...]
    timeout: float
    work_root: Path

    def __post_init__(self) -> None:
        if not self.command or not Path(self.command[0]).is_absolute():
            raise ValueError("The CLI launcher must use an absolute path.")
        if not math.isfinite(self.timeout) or self.timeout <= 0:
            raise ValueError("The CLI timeout must be finite and positive.")

    def respond(self, request: AdapterRequest) -> ScriptedOutcome:
        if "CI" in os.environ:
            return BackendError.BACKEND_DISABLED
        supervisor = Path(__file__).resolve().with_name("_cli_supervisor.py")
        try:
            with TemporaryDirectory(dir=self.work_root) as cwd:
                process = subprocess.run(
                    (sys.executable, "-I", "-B", str(supervisor), str(self.timeout), *self.command),
                    input=json.dumps(asdict(request)).encode("utf-8"),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    cwd=cwd,
                    env={},
                    check=False,
                )
        except OSError:
            return BackendError.ABNORMAL_EXIT
        if process.returncode:
            return _CLI_ERRORS.get(process.returncode, BackendError.ABNORMAL_EXIT)
        try:
            return RawResponse(process.stdout.decode("utf-8"))
        except UnicodeDecodeError:
            return RawResponse("")  # The common validator treats invalid UTF-8 as malformed.


@dataclass(frozen=True)
class ApiAdapter:
    """Reserve budget before each call to an explicitly injected transport."""

    reserve: Callable[[AdapterRequest], bool]
    transport: Callable[[AdapterRequest], ScriptedOutcome]
    environment: Environment = Environment.LOCAL

    def respond(self, request: AdapterRequest) -> ScriptedOutcome:
        if self.environment is not Environment.CLOUD or "CI" in os.environ:
            return BackendError.BACKEND_DISABLED
        try:
            allowed = self.reserve(request)
        except Exception:
            return BackendError.BUDGET_EXCEEDED
        if allowed is not True:
            return BackendError.BUDGET_EXCEEDED
        try:
            response = self.transport(request)
        except TimeoutError:
            return BackendError.TIMEOUT
        except Exception:
            return BackendError.ABNORMAL_EXIT
        if isinstance(response, (RawResponse, BackendError)):
            return response
        return BackendError.ABNORMAL_EXIT


def run_request[T](
    prompt: str,
    adapter: ScriptedAdapter | CliAdapter | ApiAdapter,
    *,
    environment: Environment = Environment.LOCAL,
    validate_response: Callable[[RawResponse], T | FormatError | DraftError] = validate_answer,
) -> T | Failure:
    """Use the selected adapter for every attempt, including format repairs."""
    if "CI" in os.environ:
        environment = Environment.CI
    if isinstance(adapter, ScriptedAdapter):
        return run_offline(prompt, adapter, validate_response)
    if environment is Environment.LOCAL and isinstance(adapter, CliAdapter):
        return run_offline(prompt, adapter, validate_response)
    if environment is Environment.CLOUD and isinstance(adapter, ApiAdapter):
        return run_offline(prompt, adapter, validate_response)
    return Failure(BackendError.BACKEND_DISABLED)
