"""Shared pytest fixtures for integration tests, which run against real services in Docker containers"""

import gc
import os
import warnings
from contextlib import closing

import docker
import pytest
from docker.errors import DockerException

DOCKER_PING_TIMEOUT = 60
NOT_CI_VALUES = frozenset({"", "0", "false"})


@pytest.fixture(scope="session", autouse=True)
def _require_docker() -> None:
    """Skip the integration tests when Docker is unreachable, or fail them on CI where Docker must be available"""
    if (error := _ping_docker()) is not None:
        reason = f"Docker is unreachable: {error}"
        if _is_ci():
            pytest.fail(f"{reason}. The integration tests must run on CI", pytrace=False)
        pytest.skip(reason)


def _ping_docker() -> str | None:
    """Ping the Docker daemon and return why it is unreachable, or None when it answers"""
    with warnings.catch_warnings():
        # The Docker SDK does not close its socket when it cannot connect. The exception keeps that socket alive, so
        # collect it after the except block, while the warning about the unclosed socket is still ignored
        warnings.simplefilter("ignore", ResourceWarning)
        try:
            with closing(docker.from_env(timeout=DOCKER_PING_TIMEOUT)) as client:
                client.ping()
            return None
        except (DockerException, OSError) as e:
            error = str(e)
        gc.collect()
        return error


def _is_ci() -> bool:
    return os.environ.get("CI", "").lower() not in NOT_CI_VALUES
