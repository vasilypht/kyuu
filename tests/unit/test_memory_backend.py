import pytest
from contracts.backend import Advance, BackendContract
from contracts.subtasks import SubtasksContract
from contracts.worker import WorkerContract

from kyuu import MemoryBackend


class Clock:
    """Stands still until a test moves it."""

    def __init__(self) -> None:
        super().__init__()
        self.now: float = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def backend(clock: Clock) -> MemoryBackend:
    return MemoryBackend(clock)


@pytest.fixture
def advance(clock: Clock) -> Advance:
    async def move(seconds: float) -> None:
        clock.now += seconds

    return move


class TestMemoryBackend(BackendContract):
    pass


class TestWorkerOnMemory(WorkerContract):
    pass


class TestSubtasksOnMemory(SubtasksContract):
    pass
