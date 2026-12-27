# Beyond Version 1.0

Version 1.0 targets local execution. The following options are outside the release scope and have no scheduled delivery date.

| Deferred area | Current boundary | When to revisit |
| --- | --- | --- |
| MCP | Strands calls Python tools directly. | A second independent client needs the same diagnostic tools. |
| Amazon Bedrock | OpenAI and Ollama are supported. | A managed AWS model endpoint is required. |
| RAG and vector databases | The assistant uses catalog, query and operational evidence. | Questions require retrieval from a separate document collection. |
| Multi-agent architecture | One agent chooses among six tools. | Separate responsibilities and permissions warrant independent agents. |
| Public hosting and cloud deployment | The dashboard runs locally. | A public service has an approved access, privacy and cost plan. |
| Additional diagnostics and automated remediation | The assistant is read-only. Operators use the Data Quality page and recovery jobs. | An operator workflow and safe approval boundary are defined. |
| Performance and source assurance | Recorded backfills cover specific samples. API polling cannot establish complete change history. | Measure live worker memory, compare successive publications, confirm source time semantics and rehearse mixed-time backup recovery. |

PostgreSQL was removed from scope. The project uses SQLite for the ingestion ledger and Dagster instance state in separate stores, and DuckDB for Silver and Gold.

The [release notes](../CHANGELOG.md) describe the current implementation.
