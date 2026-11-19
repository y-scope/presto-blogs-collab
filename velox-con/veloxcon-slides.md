# Proposed English slide content

Working proposal for the joint VeloxCon China 2026 talk. All slide-facing text is English. The 11 main slides total 18 minutes, leaving 2 minutes for Q&A. The speaker split is confirmed: Ding presents slides 1–5, Jack presents slides 6–9, and Ding returns for slides 10–11. Timing remains provisional, currently allocating 9½ minutes to Ding and 8½ minutes to Jack. Facts, sources, scope, biographies, and open decisions are recorded in the [knowledgebase](veloxcon-knowledge.md).

Story: **Production result → one investigation → schema grouping and templates → typed SQL and physical execution → plugin integration → future engine interface → agent discovery.**

Central Velox narrative: **With an appropriate representation, evolving semi-structured data can fit naturally into typed, vectorized execution. Preserving the format's intelligence at the scan boundary makes that integration efficient.**

Two audience takeaways:

- **The right storage representation makes dynamic data compatible with typed execution.**
- **The right scan boundary preserves the optimizations that make it efficient.**

Frame this as extending a Velox-based system with specialized storage, not as redesigning Velox's core operators or claiming prior systems could not process dynamic data.

## Slide 1

**CLP, Presto and Velox: PB-level Semi-structured Data Compression and Analytics for AI Agents**

Time: 0:30. Speaker: Ding.

- Ding Yuan — Co-founder and CEO, YScope
- Jack Luo — Co-founder and Core CLP Author, YScope
- VeloxCon China 2026

## Slide 2

**A petabyte a day. Five query workers.**

Time: 1:30. Speaker: Ding.

- Uber ingests approximately 25 PB of logs each month; CLP reduces storage by about 97%.
- Five Presto Native workers serve thousands of daily queries.
- Mean response time is roughly 2 seconds; 99% finish within 26 seconds.
- Agents issue more than half of CLP queries at Uber.

Suggested visual: Four large figures: ~1 PB/day, ~97% storage reduction, 5 query workers, ~2-second mean latency. Below them: “Thousands of queries per day. More than half initiated by AI agents.”

Suggested narration:

> At Uber, CLP ingests roughly a petabyte of logs every day and reduces their storage footprint by about 97%. Five Presto Native workers serve thousands of daily queries, with an average response time of roughly two seconds. More than half of those queries come from AI agents.
>
> We'll use Uber as our concrete example today. CLP also runs in much larger deployments at other hyperscalers and at the edge.
>
> What lets those five workers avoid examining almost all that data? Let's follow one investigation.

Public reference for deployment scale, storage reduction, query fleet, and latency: [Presto integration blog](https://prestodb.io/blog/2026/11/11/one-lakehouse-many-file-formats-plugging-clp-into-presto/). The agent-query share comes from the deployment material, not this citation.

Speaker note: The numerical results describe Uber's production workload. Five workers serve queries, not ingestion. The latency does not mean scanning a petabyte per query. Keep other deployment identities unnamed.

## Slide 3

**One question, several record shapes**

Time: 1:30. Speaker: Ding.

The agent's question: **“Which services are timing out, and what do their failures have in common?”**

- **Different paths:** `error.code` and `response.error.code`.
- **Different types:** an integer code or a string at the same path.
- **Repeated text:** the request ID changes, but the message template stays the same.

Illustrative records, reused throughout the talk:

```jsonl
{"service":"checkout","error":{"code":504},"message":"request 9f2c1e7a timed out"}
{"service":"checkout","error":{"code":504},"message":"request 3b7d0a41 timed out"}
{"service":"payments","response":{"error":{"code":504}},"message":"upstream unavailable"}
{"service":"checkout","error":{"code":"gateway timeout"},"message":"request 7a8b9c0d timed out"}
```

Suggested visual: Highlight the two integer paths, the string-valued code, and the repeating message text. Keep implementation details off this slide so the audience first recognizes the problem.

Suggested narration:

> An agent is investigating timeouts across several services. It starts with a question, but it may not know which fields contain the evidence.
>
> Here, checkout reports an error under `error.code`, while payments nests it under `response.error.code`. Even within checkout, the code can be an integer or a string. Meanwhile, these request messages repeat the same text around a changing ID.
>
> These properties extend beyond application logs. We encounter them in traces, metrics with evolving attributes, and agent sessions or tool-call records.
>
> We need to preserve that changing structure, compress the repetition, and find relevant evidence efficiently. How do we bring those evolving records into Velox's typed, vectorized execution without losing the storage format's advantages? Let's start with how CLP organizes these records.

Speaker note: These are illustrative records, not a measured benchmark. The opening question describes an investigation; integer-only 504 search is one deliberate step, not a complete definition of every timeout.

## Slide 4

**Dynamic records. Fixed-schema internal tables.**

Time: 2:00. Speaker: Ding.

1. **Known schemas, typed scans.** Each internal table has a fixed schema recorded during ingestion. Queries use that metadata to locate typed columns.
2. **Schema-based pruning.** Skip tables whose paths or types cannot satisfy the predicate.
3. **Polymorphism without coercion.** Different stored types produce different schema groups. Typed searches access the appropriate columns directly.

Suggested visual: Animate the four records into three internal Encoded Record Tables (ERTs), one per schema group. Records 1 and 2 share a group; records 3 and 4 have different schemas. Show each table's fixed schema, including its `service` and `message` columns. For an integer 504 search across error paths, highlight the integer columns in the first two groups and leave the string-code group unselected. Then narrow to `error.code` and show that only the first group remains relevant.

Key message: **No predefined schema required. No per-record schema discovery at query time.**

Suggested narration:

> The incoming data does not need a predefined schema, but that does not mean its schema remains unknown until query time. CLP discovers the structure during ingestion and records it explicitly.
>
> Records with the same schema go into the same internal table. Each table therefore has a known, fixed schema and typed columns. At query time, the reader uses that schema rather than navigating individual JSON objects to discover their structure. The archive's schema tree records the paths and types and lets the reader locate the corresponding tables and columns.
>
> This also lets us skip tables that cannot contain a match. And when the same field holds different types, those records belong to different schema groups. An integer-only search accesses the integer columns directly, without coercing strings or other values.
>
> Next, let's look at how CLP compresses and searches the strings in those columns.

Speaker note: This is the main technical reveal. The archive's schema tree records paths and types and lets the reader locate relevant ERTs and columns. Avoid categorically saying “no schema-on-read,” which can also describe engine-level interpretation or exposure of fields. No coercion is needed for typed access preserving stored types; queries requesting conversion or mixed-type operations may still need conversion logic. The illustrated grouping and scans describe consolidated CLP archives; fresh ingestion uses a separate representation. Wildcard-path search is supported, but any displayed `*.error.* = 504` is illustrative search intent, not portable SQL syntax. Pruning follows the predicate's stored-type semantics.

## Slide 5

**Separate repeated text from changing values.**

Time: 1:30. Speaker: Ding.

Reuse the two messages:

```text
request 9f2c1e7a timed out
request 3b7d0a41 timed out
```

Show their representation:

```text
String shape (template)        ID
request <var> timed out         s0

Template-ID column             Variable column
s0                             9f2c1e7a
s0                             3b7d0a41
```

- **Compress repetition.** Store the template once and encode variable values separately.
- **Search templates.** Match `request % timed out` against the template dictionary.
- **Scan encoded IDs.** Find matching records through their template IDs.

Suggested visual: Two messages become one template entry plus encoded variable values. Trace a pattern match from that entry to the template-ID column.

Suggested narration:

> Grouping gives us typed columns. But strings inside those columns still contain a lot of repetition.
>
> These two messages describe the same event. Only the request ID changes. CLP separates the recurring text, which we call a string shape or template, from the variable values. Each record stores a template ID and its encoded variables, preserving the original message.
>
> This helps compression, and it also changes how we search. For “request anything timed out,” we match the pattern against the template dictionary. We then scan the relevant columns for matching template IDs, instead of repeatedly matching the text of distinct messages.
>
> If the query asks for a particular request ID, we also check the variable values. The representation supports both the recurring pattern and the specific evidence.
>
> We now have known schemas, typed columns, and encoded message patterns. How do we make Presto and Velox use them?

Key message: **Repeated text becomes shared storage—and shared search work.**

Speaker note: The diagram simplifies variable encoding. Template matching happens within each dictionary being searched; it is not one global match across the entire dataset. This pattern leaves the variable unrestricted; other patterns may also require variable checks. Searching encoded data still involves decoding where needed. Hand off to Jack after the closing question.

## Slide 6

**Express the path, preserve the type.**

Time: 2:00. Speaker: Jack.

- **Today:** Presto has no engine-level Variant type. UDFs bundled with the CLP connector provide typed access to dynamic fields.
- **Execution:** planning rewrites these calls into typed references and pushes supported filters to CLP.
- **Preserve intent:** the path and stored type reach the specialized scan; a future Variant interface should retain this capability.

After identifying `error.code` as one relevant path, inspect its integer errors:

```sql
SELECT CLP_GET_STRING('service') AS service, COUNT(*) AS errors
FROM clp.default.events
WHERE CLP_GET_BIGINT('error.code') = 504
  AND CLP_GET_STRING('message') LIKE 'request % timed out'
GROUP BY 1;
```

Suggested visual: Highlight each accessor and trace “Path + stored type → typed reference → CLP scan.” Carry this exact query into slide 7.

Suggested narration:

> Presto does not yet support an engine-level Variant type. CLP therefore provides typed access to dynamic fields through user-defined functions bundled with the connector.
>
> Presto needs known expression types during planning, even though our records do not share one fixed table schema. Here, `CLP_GET_BIGINT` identifies both a field path and the stored type we want. During planning, the connector rewrites that call into a typed column reference and pushes the supported predicate down to CLP.
>
> These functions preserve the field path and stored type through planning so the scan can use them. We'll return to what a future Variant interface should preserve after showing how this executes and deploys.
>
> First, let's follow this query into CLP and Velox.

Speaker note: The BIGINT accessor selects a typed field, not arbitrary strings converted into integers. The SQL shown covers the discovered `error.code` path; it does not demonstrate wildcard syntax. Investigating `response.error.code` requires another path-aware query or the supported broader search interface. Future wildcard predicates need defined semantics, such as whether any matching field satisfying the condition is sufficient. Syntax alone does not guarantee pushdown. The future discussion is a design goal, not a claim about an announced Presto release.

## Slide 7

**Preserve specialized scans. Feed typed vectors into Velox.**

Time: 2:30. Speaker: Jack.

- **CLP:** schema pruning, template matching, filtering, and selective column scans.
- **Velox:** processes returned vectors, evaluates remaining expressions, and executes joins and aggregations.
- **Presto:** plans and coordinates distributed execution, including exchanges and global aggregation across workers.

Suggested visual: Build the diagram in two stages.

1. Follow the running query through CLP schema/template filtering → required values materialized into typed Velox vectors → partial aggregation → exchange → final aggregation. Show the result beside the final operator.
2. Add another connector's source and a join as an extension of the example, demonstrating how CLP results participate in broader relational execution.

Keep file pruning as a small annotation for eligible metadata predicates. Leave the fresh-snapshot/consolidation diagram in backup B6. The main visual should make the boundary between specialized scans and general-purpose execution clear.

Result for the four illustrative records:

| service | errors |
| --- | ---: |
| checkout | 2 |

This answers one targeted question. The payments record uses another path, and the string-valued error needs a different predicate.

Suggested narration:

> Semi-structured data arrives with changing schemas, but that does not mean every stage of execution must handle it as an unpredictable collection of objects. CLP captures that structure during ingestion and organizes the data into typed columns, making it a natural fit for Velox's execution model.
>
> Compatibility alone is not enough. CLP selects schema groups, matches templates, and filters the relevant encoded columns before materializing the required results into typed Velox vectors. The scan preserves information and optimizations that downstream operators may no longer see after decoding.
>
> Those vectors enter the normal execution pipeline. Velox evaluates remaining expressions and performs relational operations such as joins and aggregations. Presto plans and coordinates that work across workers.
>
> Our example counts errors by service. Workers can compute partial counts, exchange those results, and combine them into global counts. For our four records, the result is checkout with two matches. This answers one targeted question: the payments record uses another path, and the string-valued error needs a different predicate.
>
> We can also extend the investigation by joining these failures with deployment records, service ownership, or business data accessed through other connectors. Each source uses its own scan path, and Presto and Velox bring the results together.
>
> CLP's specialized scans also support cross-field value and text searches, allowing an investigation to begin before the user knows the relevant field paths. We'll return to exploring those keys and structures in the agent-discovery section.
>
> CLP provides efficient access to semi-structured data; the integration makes that data available to distributed analytics across the lakehouse.
>
> The next challenge is making this execution path deployable as a plugin.

Speaker note: The example omits time/service restrictions for readability; do not depict its error/message predicates as automatically pruning files through the metastore. A time range or other supported metadata filter can eliminate files before opening them. Keep the CLP-engine-to-Velox handoff explicit. CLP-S column streams are independently addressable, but do not necessarily have separate compression frames. Frame decompression can stop early, and column encodings can provide periodic restart points, for example in delta-encoded columns. Access need not decompress an entire frame or decode all values. Distinguish bytes fetched, frame decompression, column decoding, and materialized values; neither column-exclusive I/O nor arbitrary compressed seeking follows automatically. CLP columns are not themselves Velox vectors; compatible types and columnar access do not imply zero-copy or identical encodings. Decoding and materialization may be needed. Uber demonstrates production performance for the combined system, not a benchmark isolating column-to-vector mapping. Unknown fields broaden candidate columns; arbitrary substrings may require checking templates, variables, and their combinations, not just a single template-ID lookup. Use “cross-field search” rather than “global search” to distinguish it from global aggregation. Freshness, TopN, and the scoped 200,000× record-reduction measurement are in backup.

## Slide 8

**Ship the connector independently.**

Time: 2:00. Speaker: Jack.

- **Before:** native connectors required integration into the Presto/Velox source trees.
- **Now:** the coordinator and native workers load separately packaged connector plugins.
- **The bridge:** connector-owned codecs carry handles across the Java/C++ boundary.

Suggested visual:

```text
Presto Java coordinator                 Presto Native worker
┌─────────────────────┐                 ┌─────────────────────┐
│ CLP connector JAR   │  Opaque handles │ CLP shared library  │
│ Plans CLP access    │ ──────────────→ │ Decodes and scans   │
└─────────────────────┘                 └──────────┬──────────┘
                                                 ↓
                                            Velox vectors
```

Below the diagram: **CLP is the first connector to use this path end to end. Required changes shipped in Presto 0.299.**

Suggested narration:

> We have shown how CLP's scans feed Velox execution. But making that work was only part of the integration challenge. We also wanted to ship and deploy the connector independently.
>
> Presto's Java coordinator already supported connector plugins. On the native side, however, connector-specific handle structures, decoding logic, and registration required integration into the source tree.
>
> Handles describe things such as the table, selected columns, and the work assigned to a worker. Previously, the native engine needed compiled-in knowledge of those connector-specific structures.
>
> Working with Tim Meehan and the Presto community, we introduced a plugin path where the connector owns that encoding and decoding. The coordinator passes opaque handles, and the native plugin interprets them.
>
> The connector ships as a Java JAR and a native shared library, loaded at startup. CLP is the first connector to use this path end to end, and the required changes shipped in Presto 0.299. Other connectors can use the same mechanism.
>
> The plugin makes specialized execution deployable. The next question is how SQL should express these searches once Presto supports Variant.

Key message: **A new storage format can bring its specialized scans into Presto without embedding its connector implementation in the engine's source trees.**

Speaker note: Loading occurs at startup, not arbitrary hot reload. Credit Tim Meehan and the Presto community alongside YScope and Uber. Keep serialization details in backup.

## Slide 9

**Let type intent survive from SQL to the scan**

Time: 2:00. Speaker: Jack.

- The storage knows which values are integers. SQL must be able to preserve that intent.
- Selecting stored integers differs from converting strings or floating-point values to integers.
- Filters and aggregations both need explicit mixed-type, missing-field, and null semantics.
- A future Variant interface should support exact and wildcard paths, stored-type selection, and explicit conversion, preserving that intent through planning to the connector.

Suggested visual: Reuse `CLP_GET_BIGINT('error.code') = 504` from the running query. Beside it, show `SUM(CLP_GET_BIGINT('latency_ms'))` as an aggregation example when that field exists. Trace path + stored type → planner → connector → typed scan.

Speaker note: These current CLP expressions illustrate the requirement, not proposed standard Variant syntax. Such semantics should work across schema-specific tables, wide column layouts, and binary representations. Syntax alone does not guarantee pushdown. The engineering question is how the engine preserves this information so each format can use its best access path.

Handoff to Ding: “These interfaces let an agent express what it wants to find. But how does it discover which fields, types, and patterns are available? Ding will bring us back to the investigation we started with.”

## Slide 10

**Help agents discover what to ask.**

Time: 2:00. Speaker: Ding.

Return to the opening question: **“Which services are timing out, and what do their failures have in common?”**

| Starting point | Investigation |
| --- | --- |
| **Explore the structure** | Find available keys, nested paths, and types → construct a targeted query |
| **Start with a clue** | Search a code, request ID, or message fragment across fields → inspect where it occurs |

Both lead into the same loop: **Discover → query → inspect patterns and records → refine.**

- CLP already records schema structure and string templates during compression.
- That metadata can help agents identify relevant fields and recurring events.
- We are developing discovery interfaces to make this information directly accessible to agents.

Suggested visual: Place the two starting points above one investigation loop. Label existing metadata and search capabilities separately from discovery interfaces under development.

Suggested narration:

> We started with an agent asking which services were timing out. We've now seen how to execute its queries efficiently. The next opportunity is to help it decide what to ask.
>
> One starting point is structure. What keys exist in this service's data? How are they nested? Which error fields contain integers, and which contain strings or objects?
>
> Another starting point is a clue. The agent may know a request ID or a message fragment without knowing its field name. Cross-field search can find the evidence, after which the agent can inspect its structure and narrow the investigation.
>
> CLP already captures paths, types, schema groups, and string templates for compression and execution. We are developing interfaces that expose this information for discovery, so agents can use it to formulate queries and understand results.
>
> Templates offer another useful view. Instead of examining many messages that differ only in request IDs, the agent could inspect their shared pattern, then retrieve individual records as evidence.
>
> The goal is a loop: discover what exists, query it, inspect the evidence, and decide what to ask next.

Key message: **The structure used to accelerate execution can also guide the investigation.**

Speaker note: Agents already issue production SQL queries today. Proposed `SCHEMA()`, `PATTERN()`, and `SEMANTIC()` interfaces are not a deployed API claim. Metadata for an archive describes candidate structure; determining exactly which schemas or patterns occur in an arbitrarily filtered result may require query execution. Do not claim measured agent accuracy or token savings.

## Slide 11

**Dynamic data. Typed execution. Specialized scans.**

Time: 0:30. Speaker: Ding, with both speakers for Q&A.

- **The right representation:** evolving records become fixed-schema typed columns.
- **The right scan boundary:** schema and template intelligence reduce work before Velox materialization.
- **The broader opportunity:** preserve this structure through engine and agent interfaces.
- Read more: [One Lakehouse, Many File Formats: Plugging CLP into Presto](https://prestodb.io/blog/2026/11/11/one-lakehouse-many-file-formats-plugging-clp-into-presto/)
- Try it: [Open-source connector](https://github.com/y-scope/clp-plugin-presto-connector)

Suggested visual: Keep the takeaways prominent, with a small “Read more / Try it” area. A QR code can link directly to the published Presto article. Do not include the unpublished deployment blog as a public resource.

Suggested narration:

> Dynamic input does not have to mean dynamic interpretation throughout execution. CLP organizes evolving records into typed columns and preserves specialized search inside the scan. Velox then processes the results through its normal operators. The same structural information can also help agents decide what to ask next. You can read more in our Presto integration blog on prestodb.io and try the open-source connector.

Speaker note: Close the opening question: selective execution helps explain the small query fleet; the production result also includes metastore pruning and eligible TopN optimizations. It is not a benchmark attributing all gains to one mechanism. Avoid claiming that semi-structured data was previously unsuitable for Velox; the audience includes engineers already working on dynamic-schema systems.

## Backup material

### B1 — Parquet already supports semi-structured data. What is different?

- Yes. Variant preserves heterogeneous records, and shredding makes selected fields columnar.
- A fully shredded field can support direct column reads, compression, and data skipping.
- Values outside the selected field/type layout remain in binary Variant form.
- CLP groups records by their observed schemas into typed columns and reuses that structure for search.

Suggested visual: Use the three records from backup B2. Show `error` shredded as an integer beside CLP's integer, string, and object-schema groups.

Takeaway: **Accepting dynamic data and making its fields efficiently searchable are different design questions.**

Speaker note: Do not claim Parquet cannot handle semi-structured data, that shredding must be manual, or that CLP always wins. A reader can avoid binary values when the shredded columns satisfy the query. CLP's distinction also includes string-template encoding and search, beyond columnar coverage.

Source: [Parquet Variant shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md).

### B2 — What changes when the same field has several types?

```jsonl
{"error":504}
{"error":"request 9f2c1e7a timed out"}
{"error":{"code":504}}
```

| Representation | Integer | String | Object's `code` |
| --- | --- | --- | --- |
| Parquet Variant with `error` shredded as an integer | Typed column | Binary value | Inside binary value |
| CLP archive | Integer column in its schema group | Encoded string columns in its schema group | Integer column in its schema group |

- Parquet gives a field one shredded type per file; other types use the binary representation.
- CLP's schema tree distinguishes paths and types and identifies the corresponding groups.
- A known-path integer search can benefit from either layout. Mixed-type and unknown-path searches expose the difference in coverage.

Speaker note: This is one explicit shredding choice, not every possible Parquet layout. Wildcard queries must account for matching paths in unshredded values unless metadata or other guarantees exclude them. A columnar layout still needs engine support to realize its benefit. The example covers scalar/object fields; explain array handling separately if asked.

Source: [Parquet Variant shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md); CLP archive and scan examples in the Presto blog.

### B3 — Alibaba already demonstrated schema-free analysis. How does CLP differ?

**Alibaba Cloud's 2025 presentation**

- Automatically stores data in columns, separating frequent fields and combining infrequent fields.
- Extracts referenced fields from SQL, then infers expression types in a second planning stage.
- Inserts casts where needed for the chosen functions.

**CLP's approach in this talk**

- Discovers paths and stored types during ingestion and groups records by observed schema.
- Uses explicit path/type accessors in Presto, rewritten into column references and supported scan filters.
- Reuses schema metadata and string templates for compression and selective search.

Takeaway: **Dynamic-schema support is shared ground. The representation and query semantics determine how it executes.**

Speaker note: Their example turns `SUM(a)` into access with `CAST(a AS DOUBLE)`. Our typed accessor expresses stored-type selection rather than that conversion request. This is a comparison of the illustrated interfaces, not a claim that their system cannot expose other semantics. The slide does not establish their exact mixed-type encoding, template encoding, or wildcard-path execution; do not infer those are absent or claim a performance advantage over SLS without measurements.

Source: Bin Wang and Adong Fan, [Presto and Velox in Alibaba Cloud Log Analytics Service and AI related work](https://github.com/antgroup/VeloxCon/blob/main/2025/11-%E8%8C%83%E9%98%BF%E5%86%AC%E3%80%81%E7%8E%8B%E5%BD%AC.pdf), PDF page 17, “Schema-Free Analysis.”

Research note: SLS also documents automatic top-level field indexing and typed JSON extraction functions. Neither automatic discovery nor typed function syntax alone distinguishes CLP. Physical schema scope and combined-column encoding remain unconfirmed; see the [research notes](alibaba-schema-research.md).

### B4 — If both are columnar, why do string templates matter?

```text
request 9f2c1e7a timed out
request 3b7d0a41 timed out

template: request <var> timed out
variables: 9f2c1e7a, 3b7d0a41
```

- Whole-string dictionaries contain distinct messages, including their varying IDs.
- CLP separates the shared template from the variables.
- For `LIKE 'request % timed out'`, a matching template can identify many messages at once.
- The scan checks encoded template IDs; more restrictive patterns may also need variable checks.

Takeaway: **CLP reuses repeated text for search as well as compression.**

Speaker note: A reader can search a whole-string dictionary rather than evaluate every row's decoded text. The distinction is the number and structure of dictionary entries being searched. Template matching is not constant-cost arbitrary regex search, and high template diversity can reduce this advantage. Schema grouping also introduces metadata and group-management costs; universal speedup requires evidence, not just a layout diagram.

Source: CLP representation and pattern-search discussion in the Presto blog and its linked OSDI paper.

### B5 — Nested structure guides the search

```jsonl
{"response":{"error":{"code":504}}}
{"service":{"error":{"code":504}}}
{"response":{"error":{"code":"gateway timeout"}}}
```

- The same error can appear under different nested paths.
- The same path can carry different value types.
- CLP's schema tree maps paths and types to schema-specific record groups.
- Resolve candidate groups first, then scan the relevant typed columns.

Suggested visual: Highlight the two integer paths in the schema tree and their corresponding ERT columns. Leave the string-only group unselected for an integer search. Show `*.error.* = 504` as illustrative search intent, with 504 explicitly labeled as an integer, not as portable SQL syntax.

Takeaway: **Structure tells the reader where to search and which groups it can skip.**

Speaker note: Nested JSON and array operations also exist in other systems. Explain how CLP uses structure, rather than claiming exclusive support. Keep arrays in the workload discussion; before adding an array execution example, verify the chosen encoding, element access, same-element predicate semantics, and connector exposure. Do not imply that every array element in every encoding has its own independently scanned column.

Source: CLP schema-tree and physical-scan examples in the Presto blog. Alibaba's [JSON guide](https://developer.aliyun.com/article/1675299) also documents nested extraction and array operations.

### B6 — Keep fresh data searchable and older data compact

- Collectors incrementally compress incoming records into Key-Value Intermediate Representation (KV-IR).
- Flushed snapshots become queryable through metastore updates.
- Background consolidation groups closed files into CLP archives.
- The connector queries both recent snapshots and consolidated archives.
- Uber's monthly 25 PB input occupies approximately 750–850 TB in object storage.

Suggested visual: Show fresh snapshots and background consolidation joining the metastore and query path. Keep this ingestion detail in backup so slide 7 can focus on the scan-to-vector boundary.

Speaker note: Typical end-to-end freshness is 30 seconds to a few minutes, not immediate visibility at event emission. Distinguish fresh KV-IR from the columnar archive layout used in the main scan walkthrough.

### Production measurement scope

- About 30:1 compression covers the current broad Uber workload.
- The earlier 169× result covers Spark messages; 68.1:1 comes from the OSDI evaluation.
- Five workers each have 48 cores and 384 GB RAM; the deployment is intentionally over-provisioned.
- The 200,000× figure compares aggregate records covered by query time ranges with records examined after filtering, not query latency.
- No quantified agent token savings or semantic-search performance claim is established here.

### Exact TopN and freshness

- TopN shortcuts apply only when their correctness conditions hold.
- Overlapping file time ranges may require opening additional files.
- Raw event counts do not establish matching counts for arbitrary predicates.
- KV-IR snapshot flushing controls event visibility; archive consolidation can happen later.

### Additional integration details

- Handle serialization, Base64 transport, and connector-specific decoding.
- Plugin loading before catalog instantiation and a shared native factory registry.
- Required result columns, residual predicates, and vectorized materialization.
- Coordinator support in 0.296; required native support in 0.299.

### Agent investigation examples

- Schema discovery before guessing field paths.
- Message patterns that describe a failure without containing “error” or “fail.”
- A targeted query followed by retrieval of the supporting events.
- CLP+ variable-role annotation and wide events as experimental or future directions.

### Speaker introductions

- Ding Yuan — YScope co-founder and CEO; CLP inventor; systems research and production adoption.
- Jack Luo — YScope co-founder and core CLP author; Presto/Velox integration and Uber deployment; edge deployments across more than 1.5 million new-energy vehicles.
- Full user-supplied Chinese biographies are preserved in the knowledgebase.
