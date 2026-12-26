# Architecture

```mermaid
flowchart LR
  I[data/ CSV + JSON<br/>read-only] --> L[loader.py]
  L --> R[rules.py<br/>detection, severity, impact, priority]
  R --> A[ai.py<br/>explanation only]
  R --> P[planner.py]
  R --> U[app.py console]
  A --> U
  P --> U
  U -->|named approval| G[recovery.py<br/>allow-list gate]
  G --> S[(recovery_output/recovery.db<br/>staging, quarantine, registry, audit)]
  S -->|same rules rerun| R
```

The AI layer receives one incident's evidence and returns JSON. It has no handle to the staging database.

Pipeline stages: extract -> validate -> load -> reconcile -> publish_dashboard. A failed stage blocks every later stage; restart from the failed stage.
