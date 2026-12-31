# kyuu development instructions

kyuu is an open source Python library of typed task queues: many queues in one app, async and sync, on Redis and in memory. Users install it as a dependency, so the public API and the message format matter more than internal convenience.

## Skills

- Apply the `python-development` skill for Python implementation, refactoring, and review.
- Apply the `discuss-project-decisions` skill whenever a design or implementation choice has more than one reasonable option.
- Apply the `commit-messages` skill for commit messages and pull request descriptions.
- Apply the `code-documentation` skill when writing or changing docstrings and comments.
- Skills are copied from https://github.com/vasilypht/ai-development-skills; see `.agents/skills/VERSION`. Change them there, not in this repository.

## Layout

| Path | What lives there |
| --- | --- |
| `src/kyuu/routing.py` | The public API for declaring work: routers, queues, tasks, `enqueue`. |
| `src/kyuu/worker.py` | Fetching, running, retries, heartbeats, shutdown. |
| `src/kyuu/subtasks.py`, `src/kyuu/waiting.py` | Creating subtasks; waiting for them without blocking a queue. |
| `src/kyuu/backends/` | `base.py` is the contract; one module per storage. |
| `src/kyuu/codec.py` | Conversion of task arguments to JSON and back. |
| `tests/contracts/` | Test cases that every backend has to pass. |
| `tests/unit/` | Fast tests on the in-memory backend. |
| `tests/integration/` | Tests that start a real `redis-server`, marked `integration`. |
| `tests/typing_cases.py` | Checked by mypy and pyright, never executed. |

## Commands

| Task | Command |
| --- | --- |
| Set up | `uv sync` |
| Unit tests | `uv run pytest` |
| Integration tests | `uv run pytest -m integration -n 4`; needs `redis-server` 6.2+ in `PATH` |
| Lint and format | `uv run ruff check .` and `uv run ruff format .` |
| Types | `uv run pyright` and `uv run mypy` |
| Docstrings | `uv run pydoclint src` |

## Project decisions

- Python 3.12+.
- The only required dependency is structlog, so that `ctx.log` has one type everywhere. Everything else, Redis included, is an extra: most users need one backend.
- The CLI uses argparse: Typer would become a dependency of everyone who only needs the library.
- Delivery is at least once. Do not promise or imply exactly once.
- Messages are plain JSON without type tags, and the format is versioned (`FORMAT_VERSION`): old and new workers run side by side during a deploy.
- Results are stored only for subtasks created with `spawn`, for a day by default (`result_ttl`).
- A repeated parent attaches to its pending and finished subtasks and restarts the failed ones.
- kyuu does not change global logging or structlog settings unless `configure_logging` is called.
- Monitoring means Prometheus metrics and a ready Grafana dashboard, not a web interface of our own.
- Methods marked `@override` have no docstring when they add nothing to the contract in the base class.

## Ask before changing

- The public API exported from `kyuu` and the CLI flags.
- The message format and the Redis key layout.
- Dependencies and the minimum supported versions.

## Pull requests

- Follow the `commit-messages` skill. The target branch is `main`.
