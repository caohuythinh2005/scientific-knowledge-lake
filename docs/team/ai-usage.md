# Use of AI Tools

| Tool | Where it was used | Purpose | Human check |
| --- | --- | --- | --- |
| Gemini 4 Neon, OpenAI Codex | Initial project codebase | Helped draft the baseline code that the team used as its starting point. | The team reviewed the baseline code before building on it. |
| Claude Code | Cohort preparation, data validation, and Iceberg experiments | Helped script the 5 GB pipeline, write Trino integrity checks, compare partition layouts, and implement incremental Silver updates with Iceberg MERGE. | All six partitioning runs produced the same row count and checksum. All eight Silver tables matched full rebuilds at 20 GB and 39 GB. [Partitioning results](../results/partitioning-5gb.md) · [Incremental results](../../experiments/incremental/README.md) |
| Claude Code | Experiment execution and capstone report (project team) | Helped run experiment scripts and draft and format parts of the report. | The team used recorded measurements for the results and checked the generated text against its sources. [Report disclosure](../../reports/report/chapters/08_ai_tools.tex) |
