# ADR-004: ADF orchestrates, Databricks executes

**Status:** accepted

**Context.** Alternatives were (a) everything in Databricks Workflows / Lakeflow Declarative
Pipelines, or (b) everything in ADF Mapping Data Flows.

**Decision.** ADF owns scheduling, source connectivity (the Postgres connector, managed
identity to ADLS), fan-out, audit and alerting. Databricks owns every transformation through
two generic notebooks. The control DB is the single source of operational truth.

**Consequences.** Matches the organisation's existing ADF estate and skills. Source credentials
stay in ADF/Key Vault, not on clusters. Cluster start-up per table is the main cost; the
mitigations are job clusters under a policy (and instance pools), or moving the fan-out into a
single Databricks job with `for_each` tasks if table counts grow (see architecture.md, Scaling).
