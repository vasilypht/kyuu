# Roadmap

What is planned, most important first. Not a promise: the order changes with what users need.

## Now

- **Subtasks.** Create tasks from a running task, linked to it, and wait for their results.

## Next

- **Priorities.** Urgent tasks overtake the ones that already wait. To decide:
  - whether the priority belongs to a task inside one queue, to a queue among the queues of a worker, or both;
  - how low priorities still get their share under constant load;
  - whether subtasks go before new parents, so that started work is finished first.
- **Monitoring.** Prometheus metrics (`kyuu[prometheus]`) and a ready Grafana dashboard.

## Later

- Scheduled tasks (cron).
- Deduplication of tasks by a key.
- Dependencies in task parameters.
- "Run this when all subtasks are done", without a waiting parent.
- Backends: Postgres and SQLite, then RabbitMQ, then Kafka. ClickHouse as a task history.
