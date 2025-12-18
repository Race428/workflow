---
"@workflow/core": patch
"@workflow/world": patch
"@workflow/world-local": patch
"@workflow/world-vercel": patch
"@workflow/world-postgres": patch
---

perf: add events.createBatch() for batch event creation

- Add `events.createBatch()` method to World interface for creating multiple events atomically
- Implement batch event creation in world-vercel (parallel API calls)
- Implement batch event creation in world-local (sequential for ULID ordering)
- Implement batch event creation in world-postgres (single batch INSERT)
- Update runtime to use batch event creation for wait_completed events
- Optimize wait completion from O(n²) to O(n) with Set-based lookup
