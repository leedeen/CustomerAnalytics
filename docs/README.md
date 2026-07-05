# CustomerAnalytics — Design Documentation

This folder is the **architectural source of truth** for the project, maintained by the Solution Architect (SA) role. Code lives in the repo; *why the code looks the way it does* lives here.

> Diagrams are written in [Mermaid](https://mermaid.js.org/) and render automatically on GitHub and in most Markdown viewers.

## Reading order

Read these top to bottom. Each one assumes you've read the one above it.

| # | Document | What it answers | Status |
|---|----------|-----------------|--------|
| 1 | [system-design.md](system-design.md) | What are we building and how do the pieces fit together? | ✅ Stable |
| 2 | [non-functional-requirements.md](non-functional-requirements.md) | How fast / reliable / scalable must it be? | ✅ Stable (numbers are assumptions) |
| 3 | [data-model.md](data-model.md) | What is a "click event" exactly, and how is it stored? | ✅ Stable |
| 4 | [api-contract.md](api-contract.md) | What does the HTTP API accept and return? | ✅ Stable |
| 5 | [adr/](adr/) | Why did we choose X over Y? (the decision log) | ✅ Living |
| — | [glossary.md](glossary.md) | What does this word mean? (reference, read any time) | ✅ Reference |
| — | [ingest-endpoint-design.md](ingest-endpoint-design.md) | How is the `POST /v1/events` handler structured? (design ref for #003) | ✅ Stable |

## How these documents relate

```
                 system-design.md  ──────────────┐
                   (the big picture)               │ references
                          │                        ▼
        ┌─────────────────┼─────────────────┐   adr/*  (the "why" behind every
        ▼                 ▼                 ▼          major decision)
  non-functional     data-model.md     api-contract.md
  -requirements.md   (the "what")       (the "interface")
  (the "how well")
```

## Document ownership & boundaries

- **SA (these docs)** describes *design*: component boundaries, data shapes, decisions, trade-offs.
- **PM ([../TRACKER.md](../TRACKER.md))** owns *task sequencing*. Where a doc affects a task, it references the issue ID (e.g. `#002`).
- **You (junior dev)** own the *implementation*. These docs deliberately stop short of writing your Go — that's your job, reviewed by the SDEV role.

## How to propose a change

Architecture isn't frozen. If you disagree with a decision or hit a wall:
1. Open the relevant ADR and read the **Trade-offs** and **Open Questions**.
2. Ask the SA (`SA: ...`) to revisit it. If we change direction, we add a *new* ADR that supersedes the old one — we never silently rewrite history.
