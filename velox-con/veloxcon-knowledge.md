# VeloxCon China 2026 talk knowledgebase

This knowledgebase captures the discussion through November 22, 2026. It supports a joint talk by Ding Yuan and Jack Luo about CLP compression and search, integration with Presto and Velox, production deployments, and data interfaces for AI agents. The slide structure is a proposal, not a finalized deck.

## Current revision — observability-first opening, November 22, 2026

Ding requested introducing CLP as a data format and query engine for the breadth of observability data, including logs, metrics, and session logs, with Uber as one example rather than the opening. The user approved this direction. This revision supersedes earlier dated references to an Uber-led, 11-slide sequence; those sections record the evolution of the proposal, not the current ordering.

Slide 2 now shows illustrative log, metric-observation, and session-event records. Explain dynamic structure without asserting that every log or metric lacks a fixed schema. Slide 3 introduces CLP's three goals before the existing timeout example; slide 4 focuses on grouping. Slide 5 acknowledges numeric encodings and uses templates as the concrete text example, rather than suggesting that templates explain compression of every observability field. These examples illustrate the target workload, not separate measured deployment claims for every signal type.

Uber moves to slide 9, after plugin integration and before future interfaces. Its compression and latency figures remain scoped to Uber logs. The main deck is now 12 slides: slides 2, 6, and 10 have 1:00, 1:30, and 1:30 respectively; slide 7 retains three minutes. Total speaking time remains 18 minutes with Ding → Jack → Ding handoffs and nine minutes per speaker. The two-minute Q&A reservation is unchanged.

## Event and presentation requirements

- **Event:** VeloxCon China 2026, December 5, 2026, Shanghai, Alibaba Xuhui Binjiang Campus.
- **Published slot:** 17:00–17:20, shared by Ding Yuan and Jack Luo.
- **Event link:** https://www.bagevent.com/event/9290957
- **Agenda image:** https://cdn-img.bagevent.com/resource/20261112/1353084543617065.png
- **Conference theme supplied in the planning notes:** Velox 在 AI 时代：从分析引擎到统一数据执行层.
- **Audience:** engineers working on execution engines, query processing, performance, and AI/data infrastructure.
- **Confirmed English title:** CLP, Presto and Velox: PB-level Semi-structured Data Compression and Analytics for AI Agents.
- **Slide language:** English. Spoken language is not yet specified.
- **Suggested budget:** 18 minutes of content and 2 minutes of questions within the published 20-minute slot.

The earlier proposal also suggested the Chinese title “CLP、Presto 与 Velox：面向 AI Agent 的 PB 级半结构化数据分析.” The supplied English title retains compression explicitly and is the title to use for the deck.

## Agreed scope

1. Semi-structured data includes logs, telemetry and metrics with evolving attributes, traces, application events, agent session logs, and other JSON-like records. Uber logs are the detailed case study, not the limit of CLP's scope.
2. Explain both physical representation and the execution engine's expectations. A format that accepts dynamic records still needs a usable boundary with typed SQL expressions and Velox execution.
3. Explain the difficult properties of the data and how CLP obtains compression and search performance without requiring a predefined schema or a selected list of fields to columnize.
4. Make the integration challenges concrete: typed access, planning, filter pushdown, result vectors, the Java/C++ protocol boundary, native registration, and plugin loading.
5. Include production scale, compression, latency, resource use, and the fact that agents launch most CLP queries at Uber. Explain the implications for exploration without assuming all agent queries differ from human queries.
6. Discuss a future Variant interface that can express stored-type selection in filters and aggregations and preserve opportunities for physical optimization across formats. Place this after plugin integration, then close the substantive story with agent discovery.

## Proposed narrative

The approved Velox framing is: **With an appropriate representation, evolving semi-structured data can fit naturally into typed, vectorized execution. Preserving the format's intelligence at the scan boundary makes that integration efficient.** The two central takeaways are that the right storage representation makes dynamic data compatible with typed execution, and the right scan boundary preserves the optimizations that make it efficient. Introduce this question after the investigation, demonstrate the mapping and filtering before vector materialization in the execution slide, and return to it in the closing takeaways.

Do not claim dynamic data was previously unsuitable for Velox. CLP's internal typed columns map naturally to typed results, but are not themselves Velox vectors and do not imply zero-copy. The plugin is a Presto Native connector extension path integrating with Velox execution, not a generic Velox plugin architecture. Uber provides production evidence for the combined system; its results do not isolate benefits from vector mapping alone.

Include suggested spoken narration alongside slide bullets and visuals as each section is reviewed. The current opening introduces CLP as a data format and query engine for observability data, with examples spanning logs, metrics, and session records. Uber is a later production case study. The investigation uses four records to introduce changing paths, mixed types, and repeated message text before explaining the implementation.

**The structure CLP discovers during compression also helps eliminate query work and can help agents decide what to query next.**

Open with the observability workload: records have structure, but fields and types can vary across producers and events. Introduce CLP's compression-and-search goals, then follow one timeout investigation as a concrete example. Its four records connect changing paths, mixed types, and recurring text to schema grouping and specialized execution. Do not imply that all logs or metrics are inherently semi-structured.

The approved progression is **observability workload → CLP and one investigation → schema grouping and encodings → typed SQL → CLP scans and Velox execution → plugin integration → Uber production example → future engine interface → agent discovery**. Schema grouping explains how structural metadata identifies relevant typed columns and eliminates groups. Templates illustrate one encoding for recurring text, alongside the broader role of typed encodings for numeric observations and other values.

The two blogs contribute complementary material:

- The Presto blog supplies schema-specific columnar representation, typed SQL access, and the reusable native connector plugin architecture.
- The Uber blog supplies metastore pruning, production results, ingestion and freshness details, and the agent investigation direction.

Reuse the same records and SQL query across the main slides. Explain when a query deliberately narrows from unknown error paths to one discovered path; do not imply a fixed-path SQL expression searches all paths. All examples are illustrative, not a measured benchmark workload.

The proposal now has 12 main slides totaling 18 minutes. Ding presents the observability motivation, CLP introduction, investigation, schema grouping, and encodings in slides 1–5 (6½ minutes). Jack covers typed access, physical execution, deployment, Uber results, and future engine interfaces in slides 6–10 (9 minutes). Ding returns for agent discovery and closing in slides 11–12 (2½ minutes). The Ding → Jack → Ding handoffs remain; each speaker has nine minutes overall. Timing and the two-minute Q&A allocation remain provisional.

Move detailed ingestion/freshness mechanics and Alibaba/Parquet comparisons into backup. Keep the fresh-snapshot versus consolidated-archive distinction in the architecture diagram. The audience already knows dynamic-schema systems; demonstrate CLP's mechanism and scope without claiming those capabilities are exclusive to CLP.

Keep the engine discussion together through the future Variant interface, then return to the opening investigation through agent discovery. The engineering lesson is: the storage knows which values have the requested type, and the engine must preserve that intent through planning for specialized scans to use it. The three audience takeaways are how structural metadata eliminates work, how dynamic records map to typed SQL and Velox vectors, and what engine interfaces must preserve for specialized storage.

## Properties of semi-structured data

- Fields may be absent, added later, or located under different nested paths.
- The same path may hold an integer, string, object, or another type across records.
- Nested objects and arrays complicate path discovery, projection, and cardinality.
- Missing fields, explicit nulls, and incompatible types need distinct, deliberate query semantics.
- Repeated structures and recurring text coexist with changing values and high-cardinality identifiers.
- Investigative queries may know a value or message pattern before knowing the field path.
- Session histories can contain heterogeneous message and tool-event structures.

The string-template slide and narration are approved. Reuse the two timeout messages to show a shared template, a template-ID column, and separate variable values. Connect compression to pattern matching and encoded-ID scans, then hand off to the Presto/Velox integration. Scope dictionary matching locally and note that variable-specific queries require variable checks.

Keep **schema shape** separate from **string shape (template)**. The first describes record structure and types; the second describes recurring static text and variable positions within a string.

Metrics and traces may have stable schemas in some systems. The relevant scope here is their semi-structured representations, evolving attributes, and combinations with other telemetry.

The approved feature framing is: “CLP discovers and preserves evolving structure—including nested fields and mixed types—and uses that structure to compress data and narrow searches.” Demonstrate nested paths, polymorphic values, and supported wildcard-path searches. Backup slide B5 connects these properties to schema-group pruning. Arrays remain part of the workload, but a detailed array example needs verification of representation, element/predicate semantics, and Presto connector support. Avoid claiming that every array element in every encoding is independently columnar. Nested-data support by itself is not exclusive to CLP.

## CLP representation and execution

The approved schema-grouping slide emphasizes three benefits in order: known fixed schemas and typed scans within each internal table, schema-based table pruning, and polymorphism represented through distinct schema groups without coercion for stored-type selection. Its central line is “No predefined schema required. No per-record schema discovery at query time.” Schemas are discovered and recorded during ingestion, not rediscovered from individual records during archive scans. Avoid the broader claim “no schema-on-read,” and distinguish typed access from queries that explicitly request conversions. The slide's narration is approved and recorded in the proposal.

CLP discovers structure during ingestion. The schema tree records field paths and types, and records with the same observed schema are grouped into internal Encoded Record Tables (ERTs) with typed columns. This avoids requiring one globally fixed schema or a manually selected shredding schema.

“Nested tables” is acceptable explanatory language for these internal groups, but explain that they are schema-specific tables within an archive. They are not separately declared SQL tables and should not be confused with nesting in the original JSON objects.

CLP separates recurring string text from variable values. Templates are stored in a dictionary and values use appropriate encodings, including dictionaries for variable strings. Template IDs and encoded variables preserve the connection to the original records. Compression comes from shared structure, shared text, and type-specific encoding.

Query execution can reuse this representation:

- Resolve a field path and requested type through schema metadata to find relevant ERTs and columns.
- Resolve supported wildcard paths using archive-level schema information rather than rediscovering paths in every record.
- Search template and variable dictionaries where applicable before scanning encoded columns.
- For a pattern that matches an entire template with unrestricted variables, scan matching template IDs. Other patterns may also require variable checks.
- Materialize the columns and rows required by downstream operators into Velox vectors.

Jack clarified that CLP-S has independently addressable column streams, but a column does not necessarily correspond to its own compression frame. Frame decompression can terminate early, so accessing a frame does not imply decompressing it in full. Column encodings can also provide periodic restart points, such as in delta-encoded columns, allowing decoding to restart without reconstructing every preceding value; the example interval was every X rows, with no exact value specified. Distinguish physical I/O, frame decompression, column-encoding decoding, and value materialization. Their costs depend on access patterns and the available stopping/restart mechanisms, not frame boundaries alone. Do not equate a column-encoding restart point with a compression-frame seek point, or assume early termination of decompression necessarily saves equivalent I/O. No specific frame-packing policy is established by this clarification. This does not change the typed column-to-vector execution argument.

Compression does not mean zero decompression. Use “search on compressed representations” or “without full decompression,” not a blanket claim that no decoding is performed.

## Parquet comparison

Parquet is columnar. Unshredded Variant fields remain inside per-record binary values and require row-wise navigation. Shredding places selected fields into typed columns, but values outside the selected field/type schema remain in the binary representation.

Use the integer/string/object example to explain partial columnar coverage. CLP instead groups records by observed schema and preserves their typed fields in schema-specific columns. A string-template example adds a second distinction beyond field layout.

Keep this comparison in backup material so the main investigation remains focused. Detailed Variant byte layouts also belong in backup. Do not generalize evaluated compression results into an unmeasured claim that CLP beats every Parquet configuration or query workload.

## Presto and Velox integration

### Audience context and comparative framing

The audience includes Alibaba engineers familiar with dynamic-schema support. The user supplied Bin Wang and Adong Fan's 2025 talk, [Presto and Velox in Alibaba Cloud Log Analytics Service and AI related work](https://github.com/antgroup/VeloxCon/blob/main/2025/11-%E8%8C%83%E9%98%BF%E5%86%AC%E3%80%81%E7%8E%8B%E5%BD%AC.pdf). PDF page 17, “Schema-Free Analysis,” describes automatic column storage, with separate columns for frequent fields and combined storage for infrequent fields. Its coordinator first extracts columns and registers a dynamic schema, then infers types and chooses function candidates. The worker inserts casts where needed. The example `SELECT SUM(a), b FROM t GROUP BY b` changes `a` from VARCHAR to DOUBLE during planning and shows a scan-side cast.

This is concrete prior work on connecting dynamic data to Presto/Velox. Do not imply that these engines cannot accommodate dynamic data, or that CLP uniquely provides schema-free ingestion or columnar storage. Explain CLP's specific combination of ingestion-time path/type discovery, schema-specific ERTs, template encoding, and metadata-guided scans. Contrast the presented SQL-driven inference/casting approach with CLP's explicit typed field access, without implying that the Alibaba implementation supports only the illustrated interface.

The supplied slide does not describe enough of SLS's mixed-type physical encoding, template representation, or wildcard execution to compare those mechanisms conclusively. No comparative CLP/SLS benchmark has been established here.

Further [Alibaba SLS research](alibaba-schema-research.md) distinguishes query-time schema inference, current automatic field indexing, older scan mode, and the still-unconfirmed physical schema scope. SLS also documents typed JSON extraction functions. Avoid presenting either automatic field discovery or a typed function interface as exclusive to CLP.

The user requested backup slides for these questions. B1–B4 in the slide proposal cover Parquet's genuine shredding capabilities, a concrete polymorphic-field example, the Alibaba approach, and template-based search. Keep the main talk focused on CLP's mechanism and production evidence. Do not equate support for semi-structured data with identical physical access costs, or equate a columnar layout with a guaranteed end-to-end speedup.

### Dynamic data and typed execution

The typed-SQL slide and narration are approved. Lead explicitly with Presto's lack of an engine-level Variant type, then explain the connector-bundled UDFs, typed-reference rewrites, and supported predicate pushdown. Introduce future Variant requirements here: exact and wildcard field paths, stored-type selection, and opt-in coercion. Return to these requirements in the engine-interface discussion after plugin integration. Keep current exact-path SQL distinct from the broader wildcard capability and future syntax; no future Presto release is promised.

As described in the current Presto blog, Presto lacks an engine-level Variant type; its Iceberg connector maps Variant to JSON. The CLP connector currently exposes dynamic fields through functions such as `CLP_GET_BIGINT` and `CLP_GET_STRING`.

These functions express a field path and requested type. They are rewritten into typed column references during planning; the requested type participates in schema resolution rather than simply requesting a cast of arbitrary values. Supported predicates are pushed down, while remaining operations execute through Presto's normal plan.

Explain the responsibilities explicitly:

- **Presto coordinator:** SQL planning, connector optimization, metadata access, and split generation.
- **CLP engine:** format-aware schema resolution, compressed search, and supported filtering.
- **Velox:** the native execution pipeline that consumes result vectors and runs downstream operators, including aggregations and joins as planned.

### Deployable connectors

The coordinator already had Java plugin support. Presto Native historically required connector-specific code in its compiled source tree. The integration had to address connector handles, protocol decoding, native factory registration, and plugin initialization order.

The plugin architecture allows the Java side to serialize connector-specific handles into opaque bytes, and the native side to dispatch those bytes to the loaded connector. Shared libraries register connector factories at worker startup. “Runtime loading” here does not imply hot-loading into an already running worker.

CLP is the first connector described in the blog as using the complete plugin path end to end. Required native changes shipped in Presto 0.299; the coordinator serialization support shipped earlier in 0.296. Credit YScope, Uber, Tim Meehan, and the Presto community. The discussion also identified contributions and collaboration involving IBM and Meta; attribute particular work to its actual authors when naming organizations.

Use “native connector plugin architecture” rather than the broader “first native execution plugin.” Existing execution extensions and UDF plugins are a different claim.

## Production evidence and scope

These results describe the Uber CLP deployment in the source blogs.

Slide 9 preparation reference: the published [Presto integration blog](https://prestodb.io/blog/2026/11/11/one-lakehouse-many-file-formats-plugging-clp-into-presto/) supports deployment scale, storage reduction, query fleet, and latency. The agent-query share comes from the deployment material, not that public citation. The five workers serve queries, not ingestion, and the reported latency does not mean scanning a petabyte per query. Keep other deployment identities unnamed. These source and scope notes belong here rather than in slide 9's three-section proposal.

| Measure | Figure and scope |
| --- | --- |
| Raw log volume | Roughly 25 PB per month; also described approximately as a petabyte per day |
| Compressed storage | 750–850 TB for that monthly input |
| Compression | Approximately 29:1–33:1, usually summarized as about 30:1 or 97% less storage |
| Query workers | Five Presto Native workers reading from object storage; this is not the ingestion fleet |
| Query workload | Thousands of successful queries per day; hundreds of weekly active users |
| Query latency | Roughly two-second mean; 99% complete within 26 seconds for the reported workload |
| Agent use | More than half of CLP queries at Uber are issued by agents |
| Freshness | Typically 30 seconds to a few minutes from event emission, governed by snapshot flushing |
| Worker hardware | 48 cores and 384 GB RAM per worker, intentionally over-provisioned using an established SKU |
| Utilization | Blog reports typical CPU and memory utilization of 5–10%, with read rate and parallelism deliberately capped |
| Work reduction | More than 200,000× across the reported 30-day window; aggregate events covered by successful queries' time ranges divided by events examined after the three filtering tiers |

Use PB/TB consistently with the sources, not PiB/TiB. Query latency is not the time to scan a petabyte. The 200,000× figure is a reduction in examined records, not a latency speedup. No separate quantified peak-load result is established in the supplied material.

### Compression results from different workloads

- **Current Uber aggregate:** about 30:1 across the broader production workload.
- **Earlier Uber Spark-message workload:** 169×, scoped to those messages; do not use it as the current aggregate figure.
- **OSDI 2024 evaluation:** average 68.1:1 across the paper's evaluated datasets; keep separate from current production results.

The user confirmed that CLP also runs in much larger deployments at other hyperscalers and at the edge. Frame Uber as the detailed case study, not the largest deployment. Public wording: “We use Uber as our case study. CLP also runs in much larger deployments at other hyperscalers and at the edge.” Keep other deployment identities unnamed in slides and speaker notes. The user also described predominantly agent-issued queries across deployments. Do not transfer Uber's latency, compression ratio, or worker count to other deployments. Exact scales and comparison metrics for those deployments have not been specified.

## Freshness and pruning

KV-IR is an append-only streaming representation used for incremental compression and search of incoming logs. Collectors flush snapshots to object storage and publish metadata updates through Kafka to a relational metastore. Closed files can later be consolidated into immutable archives for improved compression and query locality.

Describe search pruning in execution order:

1. Metastore predicates eliminate irrelevant files before opening them.
2. Exact TopN early termination applies to eligible queries, accounting for overlapping file time ranges and actual matching-result requirements.
3. CLP schema and dictionary processing narrows the scan within each selected file.

File event counts alone do not establish how many rows match an arbitrary filter. Keep that distinction if discussing TopN beyond the high-level slide.

## Agent investigation and future interfaces

The current workload already includes agents issuing SQL queries. The motivating investigation loop is to discover available data, form a query, inspect results, and retrieve evidence for a follow-up question. This is a design requirement, not a claim that every agent produces more queries or more expensive queries than every human.

Without schema and pattern discovery, an agent may guess paths or use broad text filters. CLP's schema tree and template/variable dictionaries offer a compact basis for discovery and targeted searches.

The Uber draft describes the following interfaces as **under development**:

- `SCHEMA()` to discover field paths and types.
- `PATTERN()` to expose recurring message templates for analysis.
- `SEMANTIC()` to select relevant patterns by meaning.

Their names and SQL syntax are proposals until confirmed for the talk. CLP+ variable-role annotation is experimental. Combining logs, traces, and metrics into wide events is a future direction, not an established property of the current Uber deployment.

A dictionary of templates is not by itself a count of events under arbitrary filters. Explain whether counts come from stored statistics or execution when using an example with `COUNT(*)`. Do not invent token savings, agent accuracy improvements, or semantic-search latency results.

## Future Variant interface discussion

The user wants the engine-interface discussion to address a common Variant interface that remains compatible with efficient access to CLP and other formats, including wide columnar layouts.

The central design requirement is to preserve field-path and type intent through planning and into the reader. The interface should allow type-specific access in filters, projections, and aggregations. Distinguish selecting stored integer values from converting strings or floating-point values into integers.

Questions for the engine community:

- How should queries express stored-type selection and optional conversions separately?
- Should a type selector mean one exact stored type or a compatible family of numeric types?
- How should missing fields, nulls, and incompatible values behave?
- What information must survive optimization for a connector to access compatible typed columns directly?
- How can the same logical semantics work over wide columns, schema-specific tables, and binary Variant values?

The current CLP typed functions illustrate intent; they are not a proposed final standard. Typed syntax enables optimization opportunities but cannot guarantee pushdown in every engine, expression, or storage layout. Do not imply Variant inherently requires row-wise execution or that casts can never be optimized.

## Speaker biographies supplied by the user

### Jack Luo

罗煜 (Jack Luo) 是 YScope 联合创始人、CLP 主要作者之一。他在多伦多大学攻读博士期间参与了 CLP 的早期研发，此后主导了多个 PB 级日志压缩、搜索与分析系统的研发和落地。他是 CLP Presto/Velox 插件的核心开发者之一，主导了该插件在 Uber 的部署；同时也是 CLP 端侧日志压缩、存储与分析平台的核心开发者，推动该平台在超过 150 万辆新能源汽车上落地。目前，他正致力于为 AI Agent 提供高效的日志解析、搜索与分析能力。

### Ding Yuan

袁丁，多伦多大学电子与计算机工程系教授、加拿大研究讲座教授，YScope创始人兼 CEO，ACM SIGOPS 副主席。长期从事系统软件研究，专注于大规模计算系统的可靠性与高效数据处理。他是开源项目 CLP 的发明者，研究成果被 Uber、Amazon、Google、Microsoft、Meta 、华为等企业采用，并应用于超过150万辆智能汽车，并贡献于 Linux、Hadoop 等重要开源项目。现致力于推动新一代 AI 原生日志管理与分析技术的研发及产业化。

The biographies above are preserved as supplied. Use Ding Yuan and Jack Luo on English slides. Jack described both speakers as YScope co-founders, with Ding serving as CEO. Do not turn the doctoral-study wording into a claim about degree completion. Automotive deployment can establish breadth in the introduction without becoming a second detailed case study.

## Earlier proposal and open decisions

The supplied proposal emphasized agent needs, CLP representation, reuse of metadata, SQL/native integration, and future exploration interfaces. Preserve that progression while adding the explicit Variant discussion from the subsequent planning requirements.

Proposed audience takeaways:

- Integrate evolving data into typed SQL and native execution.
- Reduce storage and query work at PB scale through representation and metadata.
- Design interfaces that help agents discover data and retrieve evidence efficiently.

Open decisions:

- Whether the 20-minute slot includes Q&A and whether a demo is practical.
- Spoken language and the split between the two presenters.
- Which agent interfaces will be implemented and demonstrable by December 5.
- The final Variant semantics and illustrative syntax to discuss.
- Which broader deployment details to include beyond the Uber case study.
- Whether to use the existing blog figures or redraw simplified versions for projection.

Keep byte-level Variant diagrams, extensive Parquet engine comparisons, wide events, CLP+ internals, and detailed benchmark methodology in backup material unless they are essential to the selected example.

## Sources and reusable assets

- [Presto final article in this repository](../presto-blog/presto-clp-final.md)
- [Current Presto article on GitHub](https://github.com/y-scope/presto-blogs-collab/blob/main/presto-blog/presto-clp-final.md)
- [Published Presto article](https://prestodb.io/blog/2026/11/11/one-lakehouse-many-file-formats-plugging-clp-into-presto/)
- [Uber Part III draft in this repository](../uber-blog/clp-part-iii-final.md)
- [Current Uber Part III draft on GitHub](https://github.com/y-scope/presto-blogs-collab/blob/main/uber-blog/clp-part-iii-final.md)
- [Presto technical knowledge](../presto-blog/presto-clp-knowledge.md)
- [Uber technical knowledge](../uber-blog/clp-part-iii-knowledge.md)
- [OSDI 2024 paper](https://www.usenix.org/system/files/osdi24-wang-rui.pdf)
- [Earlier Uber Spark compression article](https://www.uber.com/en-GB/blog/reducing-logging-cost-by-two-orders-of-magnitude-using-clp/)
- [Connector repository](https://github.com/y-scope/clp-plugin-presto-connector)
- [Connector plugin RFC](https://github.com/prestodb/rfcs/pull/49)
- [Coordinator serialization PR](https://github.com/prestodb/presto/pull/26257)
- [Native handle dispatch PR](https://github.com/prestodb/presto/pull/27652)
- [Native connector registration PR](https://github.com/prestodb/presto/pull/27653)
- [Example JSON records](../presto-blog/images/presto-clp-figure-1-json-records.svg)
- [CLP archive structure](../presto-blog/images/presto-clp-figure-3-clp-archive.svg)
- [Plugin architecture](../presto-blog/images/presto-clp-figure-4-plugin-architecture.svg)
- [Uber ingestion and search architecture](../uber-blog/figures/clp-part-iii-figure-1-system-overview.png)
- [Uber query optimizations](../uber-blog/figures/clp-part-iii-figure-2-search-optimization.png)

The GitHub main versions were read for planning on November 18, 2026; the local blog checkout was behind main. No existing blog files were changed or synchronized as part of creating these talk materials.

## Approved execution and exploration framing

The execution slide distinguishes CLP's specialized scans from Velox's relational operators and Presto's distributed planning and coordination. Include joins with other data sources and partial/final aggregation across workers; the join diagram extends the running SQL example rather than describing a join already present in it. The execution narration is approved.

Briefly introduce cross-field value and text search in the execution section. Keep exploration of available keys, paths, types, and schema groups in the agent-discovery section after plugin integration. Cover both directions: explore structure to form a targeted query, and search a clue across fields to discover its location and refine the investigation. Distinguish metadata and search capabilities already available from agent-facing discovery interfaces under development. Unknown-key and substring searches are not uniformly reducible to one template-ID lookup.

The plugin slide and narration are approved. Explain the source-tree dependency, connector-owned handle codecs across Java/C++, and separately packaged JAR/shared-library artifacts loaded at startup. Credit Tim Meehan and the Presto community; identify CLP as the first end-to-end connector on this path and Presto 0.299 as the release containing the required changes. Transition from executing queries to helping agents discover what to ask.

The agent-discovery slide and narration are approved. Return to the timeout investigation and present two entry points—exploring structure and searching a known clue—feeding one discover/query/inspect/refine loop. Reuse existing schema and template metadata as the basis for discovery interfaces under development, with original records available as evidence. Keep arbitrary filtered-subset discovery distinct from archive metadata lookup.

The approved final ordering places future Variant at slide 9 and agent discovery at slide 10. The plugin-to-Variant transition asks how SQL should express specialized searches; the Variant-to-discovery transition asks how an agent learns which fields, types, and patterns exist. Agent discovery closes the substantive story before the final takeaway slide. Both slides retain their two-minute allocations.

## Approved narrative tightening

Keep the current order. Explain the archive schema tree explicitly in slide 4's narration. Focus slide 6 on today's typed UDF interface and defer the full wildcard/type-selection/explicit-conversion discussion to slide 9. Show the running query's result, `checkout | 2`, on slide 7, explaining that this is one targeted investigation step: the payments path and string-valued error need different predicates. Build the execution diagram in stages, first filtering and materialization into vectors through aggregation and result, then a cross-source join extension. Keep file pruning as a small annotation and fresh-ingestion/consolidation mechanics in backup B6.

The confirmed speaker split now has Ding opening (slides 1–5), Jack presenting the engineering story (slides 6–9), and Ding returning for agent discovery and the closing (slides 10–11). The return handoff after future Variant explicitly revisits the opening investigation. Total provisional speaking time is 9½ minutes for Ding and 8½ minutes for Jack, with both available for Q&A.

## Public reading material

As confirmed by the user on November 19, 2026, the Uber deployment blog is not yet published. It remains preparation material and must not be presented as a published audience resource. Use the published Presto integration article on prestodb.io for the public reading link, alongside the open-source connector on the closing slide. The results slide can link to that article for the production scale, compression, fleet, and latency figures it reports; do not imply it is the source of the agent-query share. A closing QR code can point directly to the article, without creating a separate landing page.

## Nimble and Meta collaboration context

On November 19 the user emphasized that Nimble authors/teams will attend VeloxCon and YScope plans to explore collaboration with Meta. The [Nimble research note](nimble-research.md) records a close documentation/source review. Earlier shorthand describing Nimble mainly through wide schemas and parallelism is incomplete: nested types, evolving map keys, selective/indexed access, encoded projection/slicing, compression, and metadata inspection are also documented. Distinguish CLP's observed-schema record grouping from Nimble map-key layouts, and distinguish file, serializer, and in-memory features. FlatMapVector provides a particularly relevant connection to preserving useful representations through execution. Proposed acknowledgment and collaboration directions are in the note; the main deck has not been changed pending review. No partnership announcement is authorized or established.

## CLP-on-Nimble prototype — November 19, 2026

The experiment supplied by another agent demonstrates that CLP's storage and encoding model can compose with Nimble. It does not establish a compression or query-performance advantage on the tested MongoDB sample. The saved report and measurements were reviewed for talk preparation; benchmarks were not independently rerun here. Backup slide B7 presents this as exploratory integration evidence, separate from the main production story.

### Architecture and scope

- Upstream C++ `TabletWriter` and `TabletReader` store and locate CLP's encoded streams. CLP retains its schemas, string-shape dictionaries, variable dictionaries, timestamp encodings, and search logic.
- Queries read the required compressed ranges directly from the Nimble file, without reconstructing a temporary CLP archive. Direct DuckDB access and catalog access worked.
- An adaptive integer path compares CLP candidates with one native Nimble candidate after Zstd compression. Eligible integer columns and dictionary IDs can use the winning encoding.
- The file contains a CLP-specific stream layout, not a standard Nimble/Velox document schema. Stock Velox requires a CLP adapter to interpret these documents. No Velox execution benchmark was performed.

### Measurements

The input was 901,116 MongoDB records, totaling 326,439,848 bytes of JSON, from two complete LAB files. All configurations used column Zstd level 3, dictionary level 9, and millisecond timestamp precision. The unusually high compression ratios reflect repetition in this sample, not a general workload expectation.

| Configuration | Archive size | JSON compression ratio | Compression time |
| --- | ---: | ---: | ---: |
| Rust CLP baseline | 636.6 kB | 512.8× | 1.512 s |
| Nimble container, CLP encodings | 647.1 kB | 504.5× | 1.524 s |
| Nimble container, forced native integers | 1,221.7 kB | 267.2× | 1.531 s |
| Nimble container, adaptive integers | 644.7 kB | 506.4× | 1.576 s |

Adaptive encoding reduced container-only size by 0.37%, but remained 1.28% larger than baseline and took 4.2% longer to compress. All six adaptive count-query medians were higher than baseline; the largest relative increase was approximately 46% for Q6. Do not describe query performance as uniformly equivalent based on the similar archive sizes.

Compression measurements are medians of seven interleaved runs. Query measurements are medians of nine measured executions in a ready DuckDB process, with one thread and decode cache disabled. Startup, extension loading, and catalog registration were excluded; filesystem caches were not cleared. These are `COUNT(*)` queries, not document-export measurements. All four configurations restored all records correctly and produced identical ordered JSON output; additional direct access, typed catalog, mixed-format, integer/null, projection, and aggregation checks passed in the experiment.

### Interpretation and discussion with Nimble authors

- Lowering Nimble's metadata-compression threshold from 64 KiB to 1 KiB reduced container-only overhead from about 12.2% to 1.7%. The prototype retains both CLP directory information and Nimble metadata.
- The native selection policy proposes one candidate rather than exhaustively comparing all encodings after Zstd. The forced-native result evaluates this integration and policy, not Nimble's intrinsic compression limits. Adaptive selection used run-length, mainly-constant, and variable-length integer blocks.
- Native decoding adds buffer preparation and copying. The experiment did not isolate the causes of each query regression. A useful next step is preserving native encoded buffers through filtering, alongside improved encoding selection and removal of duplicate metadata.
- Independent CLP column frames become separate Nimble streams; shared CLP compressed streams remain shared. This Rust prototype does not establish one compression frame per CLP-S column. Preserve the distinction between stream addressing, I/O, early frame-decompression termination, encoding restart points, and materialization.
- The experiment did not evaluate native Velox scans, OpenZL, FlatMap layouts, cluster indexes, stream slicing, object-storage access, or the full LAB corpus. It is not a general CLP-versus-Nimble/Velox comparison.

Suggested public wording: “We prototyped storing CLP's domain-specific encoded streams in Nimble and selectively using native integer encodings. The prototype preserved CLP's search semantics. On our MongoDB sample, storage remained close to the Rust CLP baseline, but query performance did not improve. Further work could explore deeper reader integration and encoding selection.” This establishes technical common ground, not a partnership or a committed production migration.

### Evidence and reproducibility

- [Detailed report, architecture, and reproduction commands](/home/jack/project/y-scope/duckdb-integration-nimble/experiments/nimble/README.md)
- [Final measurements and binary hashes](/home/jack/project/y-scope/duckdb-integration-nimble/experiments/nimble/mongodb-hybrid-results.json)
- [Benchmark harness](/home/jack/project/y-scope/duckdb-integration-nimble/experiments/nimble/benchmark.py)

The worktree is `/home/jack/project/y-scope/duckdb-integration-nimble`, branch `experiment/nimble-archive-20261119`, with Nimble pinned to `acead744`. At handoff, experimental changes were uncommitted in both participating repositories; the branch alone cannot retrieve the complete implementation. The report records the other revisions and build settings. These local preparation links are not public audience resources.

## OpenZL exploration — November 20, 2026

Approved framing: **“CLP designs its representation for both compression and efficient search.”** This describes system design goals, not an existing selector that explicitly optimizes query costs. “Multi-objective” is appropriate when discussing those goals; “multimodal” would confuse them with data modalities. The native experimental selector still chooses the smallest post-Zstd candidate among those admitted.

OpenZL provides composable compression graphs and can consume application-specific structure. It should not be characterized as a compressor that sees only unstructured bytes. Graphs composed of standard codecs work with the standard decoder; a new custom codec requires matching decoder support. See [OpenZL concepts](https://openzl.org/getting-started/concepts/).

### Experiment and results

Another agent explored OpenZL v0.3.0 using the same 901,116-record MongoDB sample (326,439,848 bytes of JSONL). The local reports were reviewed for this proposal; these benchmarks were not independently rerun here.

The initial work compared 1,352 physical integer, timestamp, and dictionary-ID columns. CLP's existing encodings with Zstd 3 occupied 340.5 kB. OpenZL generic 9 on decoded values occupied 425.6 kB; supplying CLP's selected encoding components reduced that to 316.8 kB, and trying CLP's candidate components reduced it to 291.2 kB. The candidate experiment took approximately 545 ms of column-compression work versus 69 ms for baseline. This includes adapter work, candidate preparation, and repeated compression, not an intrinsic OpenZL cost or whole-archive ingestion comparison.

Tracing successful graphs suggested a native CLP candidate: restartable deltas → sorted delta dictionary → byte-plane dictionary IDs → Zstd. The implementation retains absolute anchors every 65,536 rows in this Rust encoding, uses inexpensive eligibility screening, and compares final compressed sizes with existing candidates. That interval is implementation-specific, not a universal CLP-S format claim. The work adapted encoding composition, not OpenZL's shipped learned scoring model; no model was trained on MongoDB or ported into CLP.

| Metric | Baseline | Native delta-dictionary candidate enabled |
| --- | ---: | ---: |
| Complete archive | 636,596 B | 572,685 B |
| Compression wall time | 1.52 s | 1.56 s |
| Compression peak RSS | 22.3 MiB | 23.8 MiB |
| SQL benchmark process peak RSS | 107.9 MiB | 129.2 MiB |

The archive was 10.0% smaller, with much of the gain concentrated in one field. Twelve inventoried frames selected the new encoding. Several selective queries took approximately 0.3–1.5 ms longer; one small catalog query increased by 26.9%. Do not obscure those relative regressions with an aggregate dominated by a longer query. The SQL RSS measurement covers the whole worker, setup, both access routes, and all queries; it does not isolate decoder allocations.

Compression measurements are medians of five alternating, shuffled runs. Query cells are medians of eleven executions after two warmups, with one DuckDB thread and decode cache disabled. Query planning and native result materialization are timed; startup, extension loading, catalog registration, and Python result delivery are excluded. CLI restoration, direct/catalog queries, numeric aggregates, and projection checks passed in the reported experiment. New encoding tags require the updated reader; the updated reader also reads baseline archives.

### Why this matters for search

Approved extended framing: **“CLP designs its representation for both compression and efficient search—from storage access through query execution.”** Search efficiency includes local-disk and remote-object-storage access, not just predicate evaluation after decompression. Layout and ordering affect selected byte ranges, seeks versus forward reads, request count, early termination, transferred bytes, decompression, decoding, filtering, and materialization. Evaluate latency, CPU, memory, and storage-request/transfer cost together. Reading extra adjacent bytes can be preferable to many small remote requests; independently accessible ranges can also eliminate unnecessary reads. The appropriate choice depends on the workload and storage system.

This distinguishes system scope rather than claiming OpenZL ignores performance: its compression machinery can be a component of a broader searchable-storage design. CLP additionally addresses locating, fetching, and searching stored data. These are design goals and tradeoffs, not a claim that the current selector automatically models all local/S3 costs. The MongoDB experiments do not establish remote-storage performance or monetary savings. Retain the separate distinctions between physical I/O, frame decompression, encoding restart points, and value materialization; saving work at one stage does not automatically save the same amount at another.

A dictionary of absolute values can support equality filtering by finding matching dictionary IDs. A dictionary of deltas can compress better, but an absolute-value predicate generally requires accumulating changes from restart values. The native reader retains compact IDs and anchors rather than always expanding the full column; sequential batches preserve decoding state. Nevertheless, the representation changes predicate and selective-access costs.

Searching compressed data does not mean arbitrary predicates run on Zstd bitstreams. Selected frames may require decompression, after which CLP can operate on encoded representations and avoid unnecessary columns, value expansion, string reconstruction, or document materialization. A future selection policy could account for these costs alongside stored size. This experiment demonstrates improved compression with measured query tradeoffs, not a general speedup.

The OpenZL-backed variants were column experiments, not complete searchable-archive integrations. The complete-archive result uses a native CLP implementation with no OpenZL dependency. No Velox execution benchmark was performed. Backup B8 complements B7: Nimble demonstrates container composition; OpenZL demonstrates useful encoding ideas and why query costs matter. Neither experiment is part of the Uber production results or a general comparison between entire systems.

### Evidence and provenance

- [Guided column experiment](/home/jack/project/y-scope/duckdb-integration-openzl/experiments/openzl/GUIDED.md)
- [Selector and graph investigation](/home/jack/project/y-scope/duckdb-integration-openzl/experiments/openzl/SELECTION.md)
- [Native integration, validation, and reproduction](/home/jack/project/y-scope/duckdb-integration-openzl/experiments/openzl/NATIVE.md)
- [Saved native measurements](/home/jack/project/y-scope/duckdb-integration-openzl/experiments/openzl/results/native-results.json)

The native report records engine commit `c499eb8f787beb6692cf3ec7219394ee46b65596`, included on `xp/rust-optimization-nov-9-2026`, and baseline/build hashes. The user supplied repository report links pinned to integration commit `39076842`; local reports were used when that GitHub page could not be fetched. Preparation links above are local resources, not audience-facing published material.

## Approved slide refinements — November 20, 2026

Keep the 11-slide, 18-minute main sequence and Ding → Jack → Ding handoffs. Slide 3 ends with the storage/search question; slide 4 visually connects the schema tree to internal table columns. Slide 5 explicitly unifies grouping and templates through the compression-and-search framing. Slide 6 explains today's typed access; future requirements are concentrated on slide 9. Slide 7 follows one execution path through CLP selection, typed vectors, and distributed aggregation, with a small cross-source join extension. Slide 8 explicitly scopes the former source-tree requirement to Presto Native. Slide 9 contrasts stored-type selection with conversion, includes narration, and removes the unrelated latency field example. Slide 10 uses the original records to illustrate proposed discovery and follow-up queries, keeping matching error codes distinct from proof of a common cause. Slide 11 closes with two takeaways: representation for compression/search, and specialized scans feeding typed Velox execution. Nimble and OpenZL remain backups B7 and B8.

## Approved ecosystem and execution framing — November 20, 2026

Make the broader contribution explicit in the main presentation, not only in the OpenZL backup: **“CLP designs storage and execution together for semi-structured data.”** Slide 4 opens with three connected goals—represent evolving data, store it compactly, and search it efficiently—then replaces those opening bullets with the schema-grouping mechanism and its benefits. Slide 5 supplies the template-compression/search mechanism; slide 7 states **“Reduce work from storage access through vector materialization.”** This framing includes skipping data, fetching, decoding, and materialization, without claiming automatic optimization of every local-disk or S3 tradeoff. No additional main slide or time allocation is introduced.

VeloxCon emphasis: Presto is the concrete host system; the central engineering lesson is how CLP's specialized execution participates in Velox without losing useful representation-specific information. Slide 6 is “Carry query intent into specialized execution,” using the current Presto UDF interface as its example. Slide 7 has three minutes and explicitly distinguishes work before materialization, conversion into typed vectors, and downstream Velox operators. The running query needs service values downstream, while its pushed error/message filters need not become output fields. Required projections and residual expressions can change which values must be supplied. Do not imply zero-copy mapping. Slide 8 is shortened to 1½ minutes, preserving the plugin contribution and community credit while reducing handle-serialization detail. Slide 9 is “What should an engine preserve for specialized readers?” with future Presto Variant as one application. Total main-talk time remains 18 minutes and speaker allocations are unchanged. The contribution is integration with Velox, not a claimed redesign of its core operators.

Jack emphasized that CLP implements its own columnar storage format, composable encoding techniques, automatic data analysis and encoding selection, and a specialized execution engine. Its scope includes storage and query execution, not just a representation supplied to another system. Integrations with Presto/Velox and DuckDB connect CLP's specialized capabilities to broader SQL processing. Do not imply identical functionality or performance across those integrations.

Approved architectural statement: **“The integration connects CLP's specialized execution with Velox's general-purpose execution.”** Slide 7 names both execution regions and shows typed vectors crossing their boundary. The division describes the running query, not a claim that CLP cannot perform any aggregation or that Velox has no specialized operators.

Introduce CLP's full scope on slide 4, before explaining grouping: “CLP is a storage and query system for semi-structured data. It combines a columnar archive format, compression, and specialized execution.” Slide 7 must show CLP execution through the connector inside the Presto Native worker, feeding its Velox pipeline, rather than implying a separate required query service. Object storage sits outside the worker; distributed exchanges connect workers. The intended ecosystem takeaway is that CLP brings storage and specialized execution designed together for semi-structured data, while Presto and Velox connect that capability to distributed SQL and the broader lakehouse. Other engine integrations and the Nimble/OpenZL experiments remain backup material.

CLP, Nimble, OpenZL, and Velox have overlapping capabilities with different design goals and extension mechanisms. CLP includes archive storage, encoding composition and selection, compression, and readers/execution that exploit these representations for search. Nimble provides extensible columnar storage and encoding capabilities; OpenZL provides a framework for composing specialized compressors; Velox provides execution components. These are useful descriptions of emphasis, not exclusive ownership of separate layers. OpenZL can supply parts of a CLP-like compression pipeline, but search semantics, pruning, selective access, and query integration require additional design. Avoid unsupported blanket rankings of extensibility, and distinguish CLP's composition of encoding techniques from an exposed general-purpose compression-graph framework.

Keep **“CLP designs its representation for both compression and efficient search”** as the concise design message. The Nimble and OpenZL experiments illustrate possible composition and useful encoding ideas without establishing a production migration, partnership, or general performance advantage.

## CLP-S research provenance

Jack states that work on CLP-S began around 2022. Its schema-grouped semi-structured representation comes from μSlope, published at OSDI 2024, building on the original CLP work at OSDI 2021. Preserve this provenance when acknowledging Nimble or FlatMapVector; do not imply that CLP-S adopted its design from their later public work. The [timeline in the Nimble research note](nimble-research.md#historical-timeline-and-attribution) also records Alpha's description and production deployment in CIDR 2023, so a blanket claim that CLP-S predates Nimble's development is not established. A 2022 CLP-S start does precede Nimble's 2024 open-source announcement.

Jack confirmed firsthand that CLP-S development began independently around 2022 and that the team visited Meta and spoke with its team around 2023. These approximate dates are author-provided history. Preserve CLP-S's independent provenance while discussing common ground with Nimble; do not imply derivation from Nimble, a formal partnership from the visit, or knowledge of Meta's exact internal start date. The detailed provenance is recorded in the Nimble research note.

## Slide preparation notes

Moved from the slide proposal to keep each slide focused on purpose, on-screen content, and narration. These notes preserve technical scope and supporting sources for preparation. Slide 9's source and scope notes are under [Production evidence and scope](#production-evidence-and-scope).

### Slide 3

Speaker note: These are illustrative records, not a measured benchmark. The opening question describes an investigation; integer-only 504 search is one deliberate step, not a complete definition of every timeout.

### Slide 4

Speaker note: This is the main technical reveal. The archive's schema tree records paths and types and lets the reader locate relevant ERTs and columns. Avoid categorically saying “no schema-on-read,” which can also describe engine-level interpretation or exposure of fields. No coercion is needed for typed access preserving stored types; queries requesting conversion or mixed-type operations may still need conversion logic. The illustrated grouping and scans describe consolidated CLP archives; fresh ingestion uses a separate representation. Wildcard-path search is supported, but any displayed `*.error.* = 504` is illustrative search intent, not portable SQL syntax. Pruning follows the predicate's stored-type semantics.

### Slide 5

Speaker note: The diagram simplifies variable encoding. Template matching happens within each dictionary being searched; it is not one global match across the entire dataset. This pattern leaves the variable unrestricted; other patterns may also require variable checks. Searching encoded data still involves decoding where needed. Hand off to Jack after the closing question.

### Slide 6

Speaker note: The BIGINT accessor selects a typed field, not arbitrary strings converted into integers. The SQL shown covers the discovered `error.code` path; it does not demonstrate wildcard syntax. Investigating `response.error.code` requires another path-aware query or the supported broader search interface. Future wildcard predicates need defined semantics, such as whether any matching field satisfying the condition is sufficient. Syntax alone does not guarantee pushdown. The future discussion is a design goal, not a claim about an announced Presto release.

### Slide 7

Speaker note: The example omits time/service restrictions for readability; do not depict its error/message predicates as automatically pruning files through the metastore. A time range or other supported metadata filter can eliminate files before opening them. Keep the CLP-engine-to-Velox handoff explicit. CLP-S column streams are independently addressable, but do not necessarily have separate compression frames. Frame decompression can stop early, and column encodings can provide periodic restart points, for example in delta-encoded columns. Access need not decompress an entire frame or decode all values. Distinguish bytes fetched, frame decompression, column decoding, and materialized values; neither column-exclusive I/O nor arbitrary compressed seeking follows automatically. CLP columns are not themselves Velox vectors; compatible types and columnar access do not imply zero-copy or identical encodings. Decoding and materialization may be needed. Uber demonstrates production performance for the combined system, not a benchmark isolating column-to-vector mapping. Unknown fields broaden candidate columns; arbitrary substrings may require checking templates, variables, and their combinations, not just a single template-ID lookup. Use “cross-field search” rather than “global search” to distinguish it from global aggregation. Freshness, TopN, and the scoped 200,000× record-reduction measurement are in backup.

### Slide 8

Speaker note: Loading occurs at startup, not arbitrary hot reload. Credit Tim Meehan and the Presto community alongside YScope and Uber. Keep serialization details in backup.

### Slide 10

Speaker note: These current CLP expressions illustrate the requirement, not proposed standard Variant syntax. Such semantics should work across schema-specific tables, wide column layouts, and binary representations. Syntax alone does not guarantee pushdown. The engineering question is how the engine preserves this information so each format can use its best access path.

### Slide 11

Speaker note: Agents already issue production SQL queries today. Proposed `SCHEMA()`, `PATTERN()`, and `SEMANTIC()` interfaces are not a deployed API claim. Metadata for an archive describes candidate structure; determining exactly which schemas or patterns occur in an arbitrarily filtered result may require query execution. Do not claim measured agent accuracy or token savings.

### Slide 12

Speaker note: Close the opening question: selective execution helps explain the small query fleet; the production result also includes metastore pruning and eligible TopN optimizations. It is not a benchmark attributing all gains to one mechanism. Avoid claiming that semi-structured data was previously unsuitable for Velox; the audience includes engineers already working on dynamic-schema systems.

### B1 — Parquet already supports semi-structured data. What is different?

Speaker note: Do not claim Parquet cannot handle semi-structured data, that shredding must be manual, or that CLP always wins. A reader can avoid binary values when the shredded columns satisfy the query. CLP's distinction also includes string-template encoding and search, beyond columnar coverage.

Source: [Parquet Variant shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md).

### B2 — What changes when the same field has several types?

Speaker note: This is one explicit shredding choice, not every possible Parquet layout. Wildcard queries must account for matching paths in unshredded values unless metadata or other guarantees exclude them. A columnar layout still needs engine support to realize its benefit. The example covers scalar/object fields; explain array handling separately if asked.

Source: [Parquet Variant shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md); CLP archive and scan examples in the Presto blog.

### B3 — Alibaba already demonstrated schema-free analysis. How does CLP differ?

Speaker note: Their example turns `SUM(a)` into access with `CAST(a AS DOUBLE)`. Our typed accessor expresses stored-type selection rather than that conversion request. This is a comparison of the illustrated interfaces, not a claim that their system cannot expose other semantics. The slide does not establish their exact mixed-type encoding, template encoding, or wildcard-path execution; do not infer those are absent or claim a performance advantage over SLS without measurements.

Source: Bin Wang and Adong Fan, [Presto and Velox in Alibaba Cloud Log Analytics Service and AI related work](https://github.com/antgroup/VeloxCon/blob/main/2025/11-%E8%8C%83%E9%98%BF%E5%86%AC%E3%80%81%E7%8E%8B%E5%BD%AC.pdf), PDF page 17, “Schema-Free Analysis.”

Research note: SLS also documents automatic top-level field indexing and typed JSON extraction functions. Neither automatic discovery nor typed function syntax alone distinguishes CLP. Physical schema scope and combined-column encoding remain unconfirmed; see the [research notes](alibaba-schema-research.md).

### B4 — If both are columnar, why do string templates matter?

Speaker note: A reader can search a whole-string dictionary rather than evaluate every row's decoded text. The distinction is the number and structure of dictionary entries being searched. Template matching is not constant-cost arbitrary regex search, and high template diversity can reduce this advantage. Schema grouping also introduces metadata and group-management costs; universal speedup requires evidence, not just a layout diagram.

Source: CLP representation and pattern-search discussion in the Presto blog and its linked OSDI paper.

### B5 — Nested structure guides the search

Speaker note: Nested JSON and array operations also exist in other systems. Explain how CLP uses structure, rather than claiming exclusive support. Keep arrays in the workload discussion; before adding an array execution example, verify the chosen encoding, element access, same-element predicate semantics, and connector exposure. Do not imply that every array element in every encoding has its own independently scanned column.

Source: CLP schema-tree and physical-scan examples in the Presto blog. Alibaba's [JSON guide](https://developer.aliyun.com/article/1675299) also documents nested extraction and array operations.

### B6 — Keep fresh data searchable and older data compact

Speaker note: Typical end-to-end freshness is 30 seconds to a few minutes, not immediate visibility at event emission. Distinguish fresh KV-IR from the columnar archive layout used in the main scan walkthrough.

### B7 — Exploring CLP on Nimble

Speaker note: This uses a CLP-specific stream layout and a Rust CLP/DuckDB execution path. Stock Velox cannot interpret the documents without a CLP adapter; no Velox benchmark was performed. Reads access compressed ranges directly, without rebuilding a temporary CLP archive. The adaptive result was 0.37% smaller than container-only but 1.28% larger than baseline, with higher medians for all six count queries. Keep the detailed measurement table in the knowledgebase/report. Compression used seven interleaved runs; queries used nine measured executions, one thread, decode cache disabled, and filesystem caches not cleared. Results cover two repetitive MongoDB files, not the full LAB corpus or a general comparison with Nimble. OpenZL, FlatMap, indexes, stream slicing, and remote storage were not evaluated. Shared compressed streams remain shared; do not imply one frame per column. Discuss reader integration, encoding selection after compression, and duplicate metadata as follow-up work, without promising speedups or implying an announced Meta partnership.

Preparation source: [Experiment evidence and scope](veloxcon-knowledge.md#clp-on-nimble-prototype--november-19-2026), including local report and measurement links. These are preparation materials, not published audience resources.

### B8 — Smaller archives can require more query work

Speaker note: OpenZL accepts application-specific structure and composes encodings; do not describe it as seeing only opaque bytes. The OpenZL-backed configurations were column experiments. The complete searchable archive used a native CLP adaptation, not an OpenZL runtime integration or a port of its learned selector. The input was 901,116 records / 326.4 MB JSONL from two LAB MongoDB files, with much of the gain concentrated in one field. Compression time rose from approximately 1.52 s to 1.56 s. Several selective queries took roughly 0.3–1.5 ms longer; SQL-process peak RSS rose from 107.9 to 129.2 MiB, a process-wide high-water mark rather than isolated decoder memory. The new reader retains compact IDs and restart anchors; do not imply full-column expansion is always required. Existing candidate selection still minimizes post-Zstd size among admitted candidates; this is not an implemented query-aware cost model. Keep the detailed measurements and reproduction information in the knowledgebase/report.

Preparation source: [OpenZL experiment evidence](veloxcon-knowledge.md#openzl-exploration--november-20-2026). Related framework documentation: [OpenZL concepts](https://openzl.org/getting-started/concepts/).

### Ecosystem framing for B7 and B8

CLP combines a columnar archive format, compression, and a specialized execution engine. It automatically discovers structure and selects encodings, and its engine uses schema information, dictionaries, and encoded values to reduce query work. Integrations with Presto/Velox and DuckDB connect these capabilities to broader SQL processing. Nimble and OpenZL offer overlapping storage and compression capabilities that can complement this design. Avoid depicting these systems as mutually exclusive layers or ranking extensibility without identifying the particular extension mechanism. CLP composes encoding techniques; that does not imply it exposes OpenZL's general-purpose graph framework. Keep the ecosystem discussion in speaker notes unless asked.
