# Proposed English slide content

Working proposal for the joint VeloxCon China 2026 talk. All slide-facing text is English. The 12 main slides total 18 minutes, leaving 2 minutes for Q&A. The speaker split is confirmed: Ding presents slides 1–5, Jack presents slides 6–10, and Ding returns for slides 11–12. Timing remains provisional, currently allocating 9 minutes to Ding and 9 minutes to Jack. Facts, sources, scope, biographies, and open decisions are recorded in the [knowledgebase](veloxcon-knowledge.md).

Story: **Observability workload → CLP and one investigation → schema grouping and encodings → typed SQL and physical execution → plugin integration → Uber production example → future engine interface → agent discovery.**

Central Velox narrative: **With an appropriate representation, evolving semi-structured data can fit naturally into typed, vectorized execution. Preserving the format's intelligence at the scan boundary makes that integration efficient.**

Architectural framing: **The integration connects CLP's specialized execution with Velox's general-purpose execution.** CLP combines a columnar archive format, compression, and its own execution engine. Its Presto/Velox and DuckDB integrations connect those capabilities to broader SQL processing; this talk follows the Presto/Velox path.

Two audience takeaways:

- **The right storage representation makes dynamic data compatible with typed execution.**
- **The right scan boundary preserves the optimizations that make it efficient.**

Frame this as extending a Velox-based system with specialized storage, not as redesigning Velox's core operators or claiming prior systems could not process dynamic data.

Each slide has three sections: **Purpose** explains its motivation and place in the story; **Suggested slide content** contains the proposed on-screen material and visual direction; **Suggested narration** provides the spoken explanation. Technical notes and supporting sources are kept in the [knowledgebase](veloxcon-knowledge.md#slide-preparation-notes).

## Slide 1

**CLP, Presto and Velox: PB-level Semi-structured Data Compression and Analytics for AI Agents**

Time: 0:30. Speaker: Ding.

**Purpose**

Introduce CLP as a data format and query engine for observability data. Establish the broad workload before selecting one investigation or production deployment as an example.

**Suggested slide content**

- Ding Yuan — Co-founder and CEO, YScope
- Jack Luo — Co-founder and Core CLP Author, YScope
- VeloxCon China 2026

**Suggested narration**

> AI agents investigate systems through logs, metrics, and session records. These records capture different kinds of evidence, and their fields can change across services and over time. How do we store and analyze that data efficiently?
>
> I'm Ding, presenting with Jack. We're co-founders of YScope. We'll introduce CLP as a data format and query engine for observability data, then show how it works with Presto and Velox.

## Slide 2

**Observability data has structure—but not always one fixed schema.**

Time: 1:00. Speaker: Ding.

**Purpose**

Make the workload broader than application logs or one deployment. Show logs, metric observations, and session events as concrete structured records, then explain why their varying fields and types motivate a shared representation and query approach.

**Suggested slide content**

| Observability record | Illustrative content | What can vary |
| --- | --- | --- |
| Log event | `{"service":"checkout","error":{"code":504},"message":"request 9f2c1e7a timed out"}` | Error paths, value types, message text |
| Metric observation | `{"metric":"request_latency_ms","value":230,"attributes":{"service":"checkout","region":"east"}}` | Labels and attributes across producers |
| Session event | `{"session_id":"s1","kind":"tool_result","tool":"lookup_order","result":{"status":"failed","reason":"dependency unavailable"}}` | Actions, tool inputs, and result structures |

**Each record has structure. Across producers and events, that structure can evolve.**

Suggested visual: Three compact cards with colored fields rather than a dense table. Use the same colors for typed values and text as in the later CLP diagrams. These are illustrative record shapes, not a claim that CLP requires this JSON layout or that every observability dataset has a dynamic schema.

**Suggested narration**

> A log event may contain an error code and a message. A metric observation has a numeric value and attributes identifying what was measured. A session can contain messages, actions, and tool results with different structures.
>
> Each record has structure. But producers can add attributes, use different paths, or change value types. That is the semi-structured workload we mean here. Some datasets do have a fixed schema; we do not require every log or metric to be dynamic.
>
> CLP's goal is to represent and query this range of observability data efficiently. Let's use a timeout investigation to explain the mechanisms.

## Slide 3

**One question, several record shapes**

Time: 1:30. Speaker: Ding.

**Purpose**

Introduce CLP's connected storage and execution goals, then make changing paths, mixed types, and repeated text visible in four understandable records. Establish a running investigation that connects representation, SQL, execution, and agent discovery, avoiding a new example at every stage.

**Suggested slide content**

**CLP: a data format and query engine for observability data.**

- Represent evolving fields and preserve stored types.
- Compress recurring structure, text, and values.
- Reduce storage access, decoding, and query work.

Suggested reveal: Show these three goals briefly, then replace them with the running example below.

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

**Suggested narration**

> CLP designs storage and execution together. It discovers structure during ingestion, compresses recurring patterns, and uses that representation to reduce query work.
>
> To see how, consider an agent investigating timeouts across several services. It starts with a question, but it may not know which fields contain the evidence.
>
> Here, checkout reports an error under `error.code`, while payments nests it under `response.error.code`. Even within checkout, the code can be an integer or a string. Meanwhile, these request messages repeat the same text around a changing ID.
>
> How do we store these changing records compactly and search them efficiently? Let's start with how CLP organizes them.

## Slide 4

**Dynamic records. Fixed-schema internal tables.**

Time: 2:00. Speaker: Ding.

**Purpose**

Explain the first mechanism behind CLP's storage and query goals: grouping records by observed schema. Show its benefits for typed access, pruning, and polymorphism using the log example; the same grouping principle applies to other observability records.

**Suggested slide content**

1. **Known schemas, typed scans.** Each internal table has a fixed schema recorded during ingestion. Queries use that metadata to locate typed columns.
2. **Schema-based pruning.** Skip tables whose paths or types cannot satisfy the predicate.
3. **Polymorphism without coercion.** Different stored types produce different schema groups. Typed searches access the appropriate columns directly.

Suggested visual: Animate the four records into three internal Encoded Record Tables (ERTs), one per schema group. Records 1 and 2 share a group; records 3 and 4 have different schemas. Above the tables, show the archive's schema tree with the paths and stored types, and arrows to their corresponding table columns. Show each table's fixed schema, including its `service` and `message` columns. For an integer 504 search across error paths, trace the tree-to-column arrows into the first two groups and leave the string-code group unselected. Then narrow to `error.code` and show that only the first group remains relevant.

Key message: **No predefined schema required. No per-record schema discovery at query time.**

**Suggested narration**

> The incoming data does not need a predefined schema, but that does not mean its schema remains unknown until query time. CLP discovers the structure during ingestion and records it explicitly.
>
> Records with the same schema go into the same internal table. Each table therefore has a known, fixed schema and typed columns. At query time, the reader uses that schema rather than navigating individual JSON objects to discover their structure. The archive's schema tree records the paths and types and lets the reader locate the corresponding tables and columns.
>
> This also lets us skip tables that cannot contain a match. And when the same field holds different types, those records belong to different schema groups. An integer-only search accesses the integer columns directly, without coercing strings or other values.
>
> Next, let's look at how CLP compresses and searches the strings in those columns.

## Slide 5

**Separate repeated text from changing values.**

Time: 1:30. Speaker: Ding.

**Purpose**

Explain that typed columns can use encodings suited to their contents, then use recurring text as the concrete example of shared storage and shared search work. Together with schema grouping, this establishes the compression-and-search principle and gives Jack a concrete representation to connect to SQL execution.

**Suggested slide content**

Different columns have different patterns: numeric values can use numeric encodings; recurring text can use templates and encoded variables.

Text example—reuse the two messages:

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

**Suggested narration**

> Grouping gives us typed columns. Their contents have different patterns: numeric observations can benefit from numeric encodings, while text can contain recurring structure. Here we will focus on text, which appears in logs and many session records.
>
> These two messages share the same event pattern. Only the request ID changes. CLP separates the recurring text, which we call a string shape or template, from the variable values. Each record stores a template ID and its encoded variables, preserving the original message.
>
> This helps compression, and it also changes how we search. For “request anything timed out,” we match the pattern against the template dictionary. We then scan the relevant columns for matching template IDs, instead of repeatedly matching the text of distinct messages.
>
> If the query asks for a particular request ID, we also check the variable values. The representation supports both the recurring pattern and the specific evidence.
>
> This is the common idea behind both mechanisms. CLP designs its representation for both compression and efficient search. Schema groups tell us which columns can contain a match. Templates let us search repeated text once per dictionary, then scan compact IDs.
>
> We now have known schemas, typed columns, and encoded message patterns. How do we make Presto and Velox use them?

Key message: **CLP designs its representation for both compression and efficient search.**

## Slide 6

**Carry query intent into specialized execution.**

Time: 1:30. Speaker: Jack.

**Purpose**

Bridge Ding's storage explanation to the information specialized execution needs: paths, stored types, and predicates. Use Presto's typed UDF interface as the concrete implementation, then carry that exact query into the CLP–Velox execution walkthrough.

**Suggested slide content**

- **Express:** identify the field path, stored type, and predicate.
- **Preserve:** carry that information through planning to the specialized scan.
- **In Presto today:** bundled UDFs become typed references and supported scan filters.

After identifying `error.code` as one relevant path, inspect its integer errors:

```sql
SELECT CLP_GET_STRING('service') AS service, COUNT(*) AS errors
FROM clp.default.events
WHERE CLP_GET_BIGINT('error.code') = 504
  AND CLP_GET_STRING('message') LIKE 'request % timed out'
GROUP BY 1;
```

Suggested visual: Highlight each accessor and trace “Path + stored type → typed reference → CLP scan.” Carry this exact query into slide 7.

**Suggested narration**

> A specialized reader needs more than a request to return records. It needs to know which paths, stored types, and predicates the query targets. Preserving that intent lets CLP use the representation Ding just explained.
>
> Presto is our concrete host system. It needs known expression types during planning and does not yet support an engine-level Variant type, so the connector provides typed access through bundled user-defined functions. Here, `CLP_GET_BIGINT` identifies a field path and the stored type we want. Planning rewrites the call into a typed column reference and pushes the supported predicate to CLP.
>
> The function syntax is one implementation. The broader requirement is that the reader receives enough information to choose its specialized execution path.
>
> First, let's follow this query into CLP and Velox.

## Slide 7

**Preserve specialized scans. Feed typed vectors into Velox.**

Time: 3:00. Speaker: Jack.

**Purpose**

Answer the central VeloxCon question: what does this representation enable at the execution boundary? Trace CLP's specialized execution into typed Velox vectors and distributed relational processing, demonstrating why the integration preserves CLP's search capabilities while enabling broader analytics.

**Suggested slide content**

- **Before materialization — CLP:** prune schema groups, match templates, and filter encoded values.
- **At the boundary — typed vectors:** decode and materialize the values needed downstream.
- **After the boundary — Velox:** evaluate remaining expressions, join other sources, and aggregate.

Presto plans and coordinates this execution across workers.

Key message: **Reduce work from storage access through vector materialization.**

Suggested visual: Build the diagram in two stages.

1. Draw a “Presto Native worker” boundary containing “CLP specialized execution (connector)” feeding typed vectors into “Velox general-purpose execution.” Keep object storage outside the worker. Follow the running query through CLP schema/template filtering → required values materialized into typed Velox vectors → partial aggregation. Show exchanges between worker boundaries and final aggregation on a receiving worker, with the result beside the final operator.
2. Add another connector's source and a join as an extension of the example, demonstrating how CLP results participate in broader relational execution.

Label the materialization arrow “Required values → typed vectors; not automatically zero-copy.” For the running query, highlight the `service` values needed for grouping; error codes and messages are evaluated by CLP and need not be reconstructed as output fields. Keep file pruning as a small annotation for eligible metadata predicates. Leave the fresh-snapshot/consolidation diagram in backup B6. The main visual should make the boundary between specialized scans and general-purpose execution clear.

Result for the four illustrative records:

| service | errors |
| --- | ---: |
| checkout | 2 |

This answers one targeted question. The payments record uses another path, and the string-valued error needs a different predicate.

**Suggested narration**

> This integration connects CLP's specialized execution with Velox's general-purpose execution. CLP's execution runs through the connector inside each Presto Native worker and feeds typed vectors into the worker's Velox pipeline.
>
> Let's follow the query. CLP uses the schema tree to select the integer `error.code` columns, matches the message pattern against templates, and filters the relevant encoded values. The goal is to reduce work from storage access through vector materialization—not just to accept changing schemas.
>
> Only the required values from matching records are materialized into typed Velox vectors. This is the important boundary: CLP uses its schema and template knowledge before materialization, when those optimizations are available to the specialized reader.
>
> For this query, Velox needs the service values to group the matching rows. It does not need the original messages or error codes as output fields, because CLP has already evaluated those filters. If a query requests them, or leaves expressions for Velox to evaluate, the reader must supply the required values too.
>
> CLP columns and Velox vectors are different representations. Moving between them can require decoding and materialization; columnar storage does not automatically imply zero-copy execution. The benefit is doing the specialized work before that conversion and passing on only what the rest of the query needs.
>
> Velox then evaluates remaining expressions and runs ordinary relational operators. Workers compute partial counts; Presto coordinates the exchange and final aggregation across workers.
>
> The result is checkout with two matches. This is one targeted step in the investigation. The payments record uses another path, and the string-valued error needs a different predicate.
>
> The same vectors can participate in joins with deployment records or business data from another connector. Each source keeps its specialized scan; Presto and Velox bring the results together.
>
> The next challenge is making this execution path deployable as a plugin.

## Slide 8

**Ship the connector independently.**

Time: 1:30. Speaker: Jack.

**Purpose**

Explain how the execution path becomes an independently packaged connector that can be deployed. Keep the serialization explanation brief so the reusable Presto Native contribution supports, rather than displaces, the CLP–Velox execution story.

**Suggested slide content**

- **Before:** Presto Native connectors required source-tree integration.
- **Now:** the coordinator and native workers load separately packaged connector plugins.
- **The bridge:** the plugin interprets its own scan instructions.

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

**Suggested narration**

> We also wanted to ship this specialized execution independently. Presto's Java coordinator already supported plugins, but native connectors required source-tree integration.
>
> Working with Tim Meehan and the Presto community, we introduced a plugin path where the native plugin interprets its own scan instructions. The host no longer needs compiled-in knowledge of those connector-specific handles.
>
> The connector ships as a Java JAR and a native shared library, loaded at startup. Its scans run inside the worker and feed the Velox pipeline. CLP is the first connector to use this path end to end; the required changes shipped in Presto 0.299 and are available to other connectors.
>
> The plugin makes specialized execution deployable. Let's look at Uber as one production example of this integration.

Key message: **A new storage format can bring its specialized scans into Presto without embedding its connector implementation in the engine's source trees.**

## Slide 9

**A petabyte a day. Five Velox (Presto Native) query workers.**

Time: 1:30. Speaker: Jack.

**Purpose**

Validate the architecture after explaining how it works and deploys. Use Uber as one concrete production example, with results scoped to its log workload rather than defining CLP's overall observability scope.

**Suggested slide content**

- Uber ingests approximately 25 PB of logs each month; CLP reduces storage by about 97%.
- Five Presto Native workers serve thousands of daily queries.
- Mean response time is roughly 2 seconds; 99% finish within 26 seconds.
- Agents issue more than half of CLP queries at Uber.

Suggested visual: Four large figures: ~1 PB/day, ~97% storage reduction, 5 query workers, ~2-second mean latency. Below them: “Thousands of queries per day. More than half initiated by AI agents.”

**Suggested narration**

> Uber is one production example of the integration we have just described. There, CLP ingests roughly a petabyte of logs every day and reduces their storage footprint by about 97%. Five Presto Native workers serve thousands of daily queries, with an average response time of roughly two seconds. More than half of those queries come from AI agents.
>
> These measurements describe Uber's log workload. CLP also runs in much larger deployments at other hyperscalers and at the edge.
>
> These results reflect the combined system, including archive selection and specialized scans. With the production path established, what should engine interfaces preserve so other readers and workloads can benefit?

## Slide 10

**What should an engine preserve for specialized readers?**

Time: 1:30. Speaker: Jack.

**Purpose**

Turn the working typed-access example into interface requirements relevant to other Velox-based systems and formats. Use future Presto Variant support as one application, then hand back to Ding with the question of how an agent discovers what to request.

**Suggested slide content**

- **Paths:** address a known field or search across matching paths.
- **Stored types:** select integer values without automatically converting other types.
- **Explicit conversion:** request coercion when the query needs it.

Suggested visual: Reuse `CLP_GET_BIGINT('error.code') = 504` from the running query. Contrast “Select stored integers” with “Convert values to integers” as two different requests, without inventing future SQL syntax. Trace path + stored type + conversion intent → planner → connector → scan. Label this as engine-to-reader interface requirements, with “Future Presto Variant support” as one application.

**Suggested narration**

> The interface question goes beyond this connector. A reader can exploit specialized representations only if the engine preserves the query's meaning through planning. Today's CLP functions demonstrate one way to carry that information; future Presto Variant support is one place to make it easier to express.
>
> Selecting values stored as integers is a different request from converting strings or floating-point values into integers. Both are useful, but the engine needs to keep that distinction through planning so the connector can choose the appropriate access path.
>
> The interface should also let us name an exact path or search across matching paths. These requirements apply to aggregations as well as filters: which stored types participate, which values are converted, and how missing fields and nulls behave must be defined.
>
> These semantics should work with schema-specific tables, wide columns, or binary values. The engine preserves the request; each reader decides how best to execute it. Syntax alone is not enough—the information must reach the scan.

Handoff to Ding: “These interfaces let an agent express what it wants to find. But how does it discover which fields, types, and patterns are available? Ding will bring us back to the investigation we started with.”

## Slide 11

**Help agents discover what to ask.**

Time: 2:00. Speaker: Ding.

**Purpose**

Return to the opening investigation and show why executing one fast query is not the whole task. Use the original records to illustrate how existing structural information could guide follow-up queries through discovery interfaces under development, closing the agent story with a concrete next step.

**Suggested slide content**

Return to the opening question: **“Which services are timing out, and what do their failures have in common?”**

| Starting point | Investigation |
| --- | --- |
| **Explore the structure** | Find available keys, nested paths, and types → construct a targeted query |
| **Start with a clue** | Search a code, request ID, or message fragment across fields → inspect where it occurs |

Both lead into the same loop: **Discover → query → inspect patterns and records → refine.**

- CLP already records schema structure and string templates during compression.
- That metadata can help agents identify relevant fields and recurring events.
- We are developing discovery interfaces to make this information directly accessible to agents.

Suggested visual: Use the original four records in an illustrative three-step workflow: (1) the first query returns `checkout | 2`; (2) structure discovery reveals integer `response.error.code` and string-valued `error.code`; (3) the agent queries those paths/types separately and inspects the supporting records. Show the shared message template beside the checkout records. Label the discovery workflow as proposed, using existing metadata and search capabilities with interfaces under development. A small alternate entry arrow shows “Start with a clue → cross-field search.”

**Suggested narration**

> We started with an agent asking which services were timing out. We've now seen how to execute its queries efficiently. The next opportunity is to help it decide what to ask.
>
> Our first query found two checkout records. But it did not examine every way these services report failures. In this proposed discovery workflow, the agent learns that there is another integer path, `response.error.code`, and that `error.code` also has string values.
>
> It can then query those paths and types separately and inspect the underlying records. The payments record becomes a lead to investigate; finding another 504 does not establish that it has the same cause. For the checkout messages, the shared template exposes the repeated pattern while the individual records preserve the evidence.
>
> An investigation can also start with a clue, such as a request ID or message fragment, before the field name is known. CLP's cross-field search can locate that evidence, after which the agent can inspect its structure and narrow the search.
>
> CLP already captures paths, types, schema groups, and templates for compression and execution. We are developing discovery interfaces to expose this information directly to agents.
>
> The goal is a loop: discover what exists, query it, inspect the evidence, and decide what to ask next.

Key message: **The structure used to accelerate execution can also guide the investigation.**

## Slide 12

**Dynamic data. Typed execution. Specialized scans.**

Time: 0:30. Speaker: Ding, with both speakers for Q&A.

**Purpose**

Leave the audience with two linked ideas: representation serves compression and search, and specialized execution connects naturally to Velox through typed vectors. Close without introducing another mechanism, and provide a clear route to the article and connector.

**Suggested slide content**

- **CLP designs its representation for both compression and efficient search.**
- **Specialized scans preserve those benefits; typed vectors bring the results into Velox execution.**
- Read more: [One Lakehouse, Many File Formats: Plugging CLP into Presto](https://prestodb.io/blog/2026/11/11/one-lakehouse-many-file-formats-plugging-clp-into-presto/)
- Try it: [Open-source connector](https://github.com/y-scope/clp-plugin-presto-connector)

Suggested visual: Keep the takeaways prominent, with a small “Read more / Try it” area. A QR code can link directly to the published Presto article. Do not include the unpublished deployment blog as a public resource.

**Suggested narration**

> CLP designs its representation for both compression and efficient search. Specialized scans use that representation to reduce work, then feed typed vectors into Velox's normal operators. The same structural information can help agents decide what to ask next. Read more in our Presto integration blog and try the open-source connector.

## Backup material

### B1 — Parquet already supports semi-structured data. What is different?

**Purpose**

Answer the likely question about Variant and shredding by distinguishing data support from columnar coverage and search behavior. Keep the comparison in backup so it can address audience concerns without interrupting the main CLP example.

**Suggested slide content**

- Yes. Variant preserves heterogeneous records, and shredding makes selected fields columnar.
- A fully shredded field can support direct column reads, compression, and data skipping.
- Values outside the selected field/type layout remain in binary Variant form.
- CLP groups records by their observed schemas into typed columns and reuses that structure for search.

Suggested visual: Use the three records from backup B2. Show `error` shredded as an integer beside CLP's integer, string, and object-schema groups.

Takeaway: **Accepting dynamic data and making its fields efficiently searchable are different design questions.**

**Suggested narration**

> Parquet supports heterogeneous data through Variant, and shredding can make selected fields directly columnar. The question is how much of the data the selected fields and types cover. Values outside that layout remain in binary form. CLP groups records by their observed schemas and also uses string templates for search. The distinction is how the representation supports the particular query, not whether either format can accept semi-structured data.

### B2 — What changes when the same field has several types?

**Purpose**

Make B1's coverage distinction concrete through one explicit shredding choice and three stored types. Explain when both layouts can use typed columns and when mixed-type access changes the work, rather than asserting a universal performance advantage.

**Suggested slide content**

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

**Suggested narration**

> Here we have deliberately shredded error as an integer. That puts 504 in a typed column, while the string and object values remain in binary form. CLP places these records in different schema groups, with typed columns for each observed path and type. An integer-only search at a known path can benefit from either layout. Reading mixed types or searching across unknown paths makes the difference in columnar coverage more relevant.

### B3 — Alibaba already demonstrated schema-free analysis. How does CLP differ?

**Purpose**

Connect the talk to a prior VeloxCon presentation that this audience may know. Acknowledge shared dynamic-schema goals while comparing documented representation and query semantics, keeping unverified implementation details out of the comparison.

**Suggested slide content**

**Alibaba Cloud's 2025 presentation**

- Automatically stores data in columns, separating frequent fields and combining infrequent fields.
- Extracts referenced fields from SQL, then infers expression types in a second planning stage.
- Inserts casts where needed for the chosen functions.

**CLP's approach in this talk**

- Discovers paths and stored types during ingestion and groups records by observed schema.
- Uses explicit path/type accessors in Presto, rewritten into column references and supported scan filters.
- Reuses schema metadata and string templates for compression and selective search.

Takeaway: **Dynamic-schema support is shared ground. The representation and query semantics determine how it executes.**

**Suggested narration**

> Alibaba's previous presentation already demonstrated schema-free analysis, so automatic discovery alone is not the distinction. Their illustrated planning path infers expression types and inserts casts where needed. Our example explicitly selects a stored path and type, which the connector carries into CLP's schema-grouped scans. These are different illustrated choices for representing and querying dynamic data; the presentation does not establish every detail of their storage or search implementation.

### B4 — If both are columnar, why do string templates matter?

**Purpose**

Explain the additional search opportunity beyond typed column scans by contrasting whole-message dictionaries with shared templates. Expand slide 5 when the audience asks why compression structure can reduce pattern-matching work.

**Suggested slide content**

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

**Suggested narration**

> A whole-string dictionary can avoid matching the same message repeatedly, but messages with different request IDs are still distinct entries. CLP separates the common template from those IDs. For this pattern, we can match the template and then scan its IDs. A query constraining the request ID also needs variable checks. The benefit comes from sharing search work across messages with the same recurring structure.

### B5 — Nested structure guides the search

**Purpose**

Show how schema metadata helps when a value's path is unknown or varies between records. Extend the main known-path query to wildcard-path search while distinguishing the benefit of structure-guided execution from nested-data support alone.

**Suggested slide content**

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

**Suggested narration**

> Sometimes we know the value we want but not its exact path. CLP can resolve matching paths and stored types through the schema tree, identify the relevant internal tables, and scan their integer columns. In this example, the string-valued code does not participate in an integer-only search. Nested-data support is common; the point here is how the recorded structure guides selective execution.

### B6 — Keep fresh data searchable and older data compact

**Purpose**

Answer how ingestion freshness coexists with the schema-grouped archives shown in the main talk. Separate recent snapshots from consolidated storage so the archive explanation does not imply that new data must wait for consolidation before it can be queried.

**Suggested slide content**

- Collectors incrementally compress incoming records into Key-Value Intermediate Representation (KV-IR).
- Flushed snapshots become queryable through metastore updates.
- Background consolidation groups closed files into CLP archives.
- The connector queries both recent snapshots and consolidated archives.
- Uber's monthly 25 PB input occupies approximately 750–850 TB in object storage.

Suggested visual: Show fresh snapshots and background consolidation joining the metastore and query path. Keep this ingestion detail in backup so slide 7 can focus on the scan-to-vector boundary.

**Suggested narration**

> Fresh data does not have to wait for a consolidated archive. Collectors write compressed intermediate snapshots, and metastore updates make those snapshots queryable. Background consolidation later builds the schema-grouped archives we have discussed. The connector can query both representations. This separates the freshness requirement from the work of organizing older data for compact storage and columnar search.

### B7 — Exploring CLP on Nimble

**Purpose**

Provide concrete evidence for a constructive discussion with Nimble authors about composing storage and encoding capabilities. Show what the prototype established and what it did not, motivating reader-integration questions without presenting it as a performance win or a Velox benchmark.

**Suggested slide content**

- Preserve CLP's schema groups, string templates, dictionaries, and search semantics.
- Store encoded streams through Nimble's tablet APIs; selectively reuse native integer encodings.
- Prototype validated on 901,116 MongoDB records (326.4 MB JSON).
- Adaptive archive: 1.28% larger than Rust CLP baseline; no demonstrated query-performance improvement.
- Next question: How can Nimble and Velox consume these encodings while preserving CLP's selective search?

Suggested visual: Show two connected paths:

```text
Write: CLP ingestion + encodings → optional native integer encodings → Nimble tablet
Read:  Nimble stream lookup → CLP adapter + specialized search → DuckDB results
```

Label the read path “Prototype.” Put “Future: deeper Nimble/Velox reader integration” beside a separate dashed arrow, so the diagram does not imply that Velox was tested.

Takeaway: **The prototype demonstrates composition. Performance benefits remain to be established.**

**Suggested narration**

> We explored whether CLP's representation could compose with Nimble. The prototype preserved CLP's search semantics and selectively reused Nimble encodings. It did not improve performance on this sample. The interesting next step is deeper reader integration—preserving useful encoded representations through filtering, instead of introducing conversion and copying.

### B8 — Smaller archives can require more query work

**Purpose**

Use the OpenZL-inspired experiment to explain why searchable storage must evaluate encoding choices against query costs as well as size. Extend that lesson to layout and access patterns on local and remote storage, connecting compression to the complete search path.

**Suggested slide content**

- OpenZL exploration revealed a useful composition: deltas → dictionary of deltas → byte-plane IDs → compression.
- CLP adapted it into a native encoding candidate, using Zstd without an OpenZL dependency.
- On one MongoDB sample, the complete archive became **10.0% smaller**.
- Several selective queries became slower; SQL-process peak memory increased.
- Search cost also depends on layout, ordering, seeks, forward reads, and remote requests.

Suggested visual: Contrast two representations of a numeric column:

| Representation | Searching for an absolute value |
| --- | --- |
| Dictionary of values | Find matching dictionary IDs, then scan IDs |
| Dictionary of deltas | Look up changes and accumulate them from restart values |

Below the comparison: “Sample archive: 636.6 kB → 572.7 kB. Smaller storage did not mean uniformly cheaper queries.” Label this as a Rust CLP/DuckDB experiment, not an Uber or Velox measurement.

Takeaway: **CLP designs its representation for both compression and efficient search—from storage access through query execution.**

**Suggested narration**

> OpenZL helped us discover a better combination of familiar techniques. We incorporated that combination into CLP and obtained a smaller archive. But some queries became slower: a dictionary of changes is less directly useful for searching absolute values. This is why searchable storage must evaluate an encoding by the query work it enables or introduces.
>
> The same principle extends to storage access. Layout and ordering determine which bytes we fetch, whether we seek or read forward, and how soon we can stop. Those choices have different costs on local disks and remote object storage such as S3. Reading a little extra sequentially may cost less than making many small remote requests; selective range access can avoid unnecessary reads elsewhere.
>
> OpenZL provides compression machinery that can participate in this design. CLP also addresses how the stored data is located, fetched, and searched. These are design considerations beyond our local experiment, not measured S3 results or a claim that today's encoding selector models all these costs.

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
