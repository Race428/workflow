---
"@workflow/core": patch
"@workflow/world": patch
"@workflow/world-local": patch
"@workflow/world-postgres": patch
"@workflow/world-vercel": patch
---

perf: implement event-sourced architecture for runs, steps, and hooks

- Add run lifecycle events (run_created, run_started, run_completed, run_failed, run_cancelled, run_paused, run_resumed)
- Update world implementations to create/update entities from events via events.create()
- Entities (runs, steps, hooks) are now materializations of the event log
- This makes the system faster, easier to reason about, and resilient to data inconsistencies
