"""Shared contracts are plain modules, so pytest has to be told to rewrite their asserts."""

import pytest

pytest.register_assert_rewrite("contracts.backend", "contracts.subtasks", "contracts.worker")
