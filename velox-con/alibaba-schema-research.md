# Alibaba SLS dynamic schema research

Research checked November 18, 2026, for the VeloxCon backup discussion. SLS supports evolving fields through several mechanisms. Its dedicated/combined-column split resembles selective field materialization, but the available sources do not establish equivalence to Parquet Variant shredding.

## The 2025 presentation

Page 17 of [Bin Wang and Adong Fan's presentation](https://github.com/antgroup/VeloxCon/blob/main/2025/11-%E8%8C%83%E9%98%BF%E5%86%AC%E3%80%81%E7%8E%8B%E5%BD%AC.pdf) describes automatic column storage, separate columns for frequent fields, and combined columns for infrequent fields. It does not define whether frequency means occurrence or query frequency. Query planning extracts referenced fields, infers required types, and adds casts. This is a schema required by a query, not necessarily an inventory of schemas observed in storage.

The slide does not disclose combined-column encoding, mixed-type representation, field-ID scope, or cross-file schema reconciliation. Do not label its combined storage a row-wise binary Variant fallback.

## New fields in current SLS documentation

[Automatic field indexing](https://www.alibabacloud.com/help/en/sls/automatic-field-indexing), updated July 23, 2026, continuously discovers top-level fields and creates text indexes with statistics enabled. It is allowlisted, applies to Standard Logstores, and requires full-text indexing. Nested JSON fields are not automatically expanded by this feature. Numeric/JSON index types require explicit configuration; SQL can attempt numeric conversion and treats incompatible values as NULL. It supports up to 1,024 automatically discovered field indexes per Logstore. New index data is generated immediately for eligible incoming fields, while configurations appear later. Earlier data requires reindexing.

These are Logstore-level index settings. They do not establish the granularity of physical column-schema metadata.

A [November 9, 2026 engineering post](https://www.alibabacloud.com/blog/no-more-manual-index-maintenance-sls-automatically-indexes-new-log-fields-for-search-and-analysis_603747) makes the semantics more explicit: auto-discovered fields use text to tolerate changing values, and numeric aggregation behaves like `SUM(TRY_CAST(x AS DOUBLE))`. Index construction starts at ingestion; configuration synchronization follows. This confirms automatic discovery and conversion semantics for this feature, not its physical byte layout or equivalence to the presentation's combined columns.

## What schema information users and agents can obtain

The official [SLS MCP server](https://help.aliyun.com/en/sls/sls-mcp-server) exposes `sls_get_logstore_index`, taking a project and Logstore. It returns index configuration; its parameters do not select a time range or row predicate. The [PostgreSQL-compatible interface](https://www.alibabacloud.com/help/en/sls/use-the-postgresql-protocol-to-access-sls) also exposes field names and types through `information_schema.columns`.

The [Cloud Monitor Logstore onboarding workflow](https://help.aliyun.com/en/cms/cloudmonitor-2-0/manage-the-logstore) discovers fields using index configuration plus recent log samples, ten by default, and recursively parses nested JSON. This is evidence for one discovery workflow, not a statement about every SLS metadata capability.

Distinguish a field registry, sampled structure, and exact observed schemas in selected data. A registry entry alone does not prove that a field occurs in a chosen time/service slice; sampling can miss rare shapes. The reviewed interfaces do not establish a metadata-only exact subset-schema operation. They also do not establish that implementing one would necessarily be expensive for SLS.

## Older scan mode and nested JSON access

The [2023 Schema-on-Read explanation](https://developer.aliyun.com/article/1176753) describes extracting requested columns from the SQL, initially treating them as VARCHAR, and scanning raw records to find values. Missing fields yield NULL. This explains how queries can span records with changing fields without an upfront table declaration. It does not prove the 2025 automatic-column-storage implementation uses the same scan path.

The [August 2025 JSON guide](https://developer.aliyun.com/article/1675299) recommends flattening stable nested structures before storage, indexing frequently queried JSON leaf paths, and using JSON functions for other access. It also documents `json_extract_long`, `json_extract_double`, and `json_extract_bool`. Typed extraction therefore is not unique to CLP. Their precise coercion semantics and physical pushdown require separate verification; an explicitly typed return value alone does not establish stored-type selection or direct column access.

## Per-file versus global schema

The [SIGMOD 2021 LogStore paper](https://users.cs.utah.edu/~lifeifei/papers/logstore-sigmod21.pdf), sections 2.2 and 3.2, describes a controller-managed catalog and self-contained LogBlock files carrying schema and column metadata. However, the paper describes LogStore as a database that can support services such as SLS; it does not establish that this is the storage implementation in the 2025 presentation. Treat it as related research, not proof of SLS internals.

The defensible answer for the presented SLS design remains: query schema is inferred during planning; index configuration is managed at Logstore scope; physical schema scope across files is unconfirmed. These scopes can coexist.

The [SLS storage documentation](https://help.aliyun.com/zh/sls/data-tamper-proof) identifies Pangu as its persistence layer, consistent with the 2025 presentation. This further cautions against treating the separate OSS-backed LogStore paper as documentation of the presented implementation. Searches of SLS engineering articles, documentation, and public research did not locate a specification of the combined-column encoding or cross-file schema resolution.

## Implications for our comparison

- Acknowledge dynamic-schema support, column storage, automatic field discovery, and typed JSON functions.
- Describe selective field materialization as a resemblance to shredding, not format equivalence.
- Explain CLP's observed-schema groups, path/type metadata, template encoding, and scan pruning directly.
- Do not claim SLS cannot discover schemas for a data subset. No reviewed source establishes its exact metadata coverage or cost for that operation.
- For CLP, distinguish metadata for selected archives/groups from exact schemas in an arbitrary filtered result. The latter may require predicate evaluation to identify matching groups.
- Questions for the speakers: How are combined columns encoded? Where are field/path/type dictionaries scoped? How are new fields reconciled across files? Can metadata enumerate observed schemas for a selected time/service range? How are polymorphic values preserved and queried?
