# Nimble research for VeloxCon and potential Meta collaboration

Reviewed November 19, 2026. This note supports talk framing and technical discussion; it does not announce a collaboration or integration. The user says Nimble authors/teams will attend and YScope plans to explore collaboration with Meta. No main slide changes have been made from this research yet.

## Main conclusion

Treat Nimble as related engineering work with useful common ground. Describing it as only a wide-table/parallelism format, or contrasting it with CLP as lacking structure, dynamic keys, compression, or efficient search, would be misleading. Distinguish Nimble's file reader/writer, its serializer/projector, and Velox's in-memory FlatMapVector. Features and constraints are not interchangeable across these components.

Our contribution to explain is CLP's combination of observed-schema record grouping, typed field access, string-template/variable representation, specialized search, and production integration. Supporting nesting or being columnar is not an exclusive distinction. No CLP/Nimble comparative benchmark was established by this review.

## Evidence and scope

### Typed nested storage and evolving map keys

The inspected Nimble schema explicitly includes rows, arrays, maps, and flat maps. VeloxWriter accepts a typed Velox input. FlatMapFieldWriter creates value writers for newly observed map keys and appends their children to the schema; each uses the input map's value type. This establishes dynamic key discovery within a typed map, not arbitrary JSON polymorphism at a path without an additional representation. The selected code does not establish a CLP-like complete-record schema grouping policy.

Sources pinned to Nimble commit `acead744054eb006da753390ba80d3b6a29212ce`:

- [Schema kinds](https://github.com/facebookincubator/nimble/blob/acead744054eb006da753390ba80d3b6a29212ce/dwio/nimble/velox/Schema.fbs)
- [Writer input contract](https://github.com/facebookincubator/nimble/blob/acead744054eb006da753390ba80d3b6a29212ce/dwio/nimble/writer/VeloxWriter.h)
- [Flat-map field writer](https://github.com/facebookincubator/nimble/blob/acead744054eb006da753390ba80d3b6a29212ce/dwio/nimble/velox/FieldWriter.cpp#L2053)

### FlatMapVector preserves a physical organization through execution

Meta's [FlatMapVector article](https://velox-lib.io/blog/flatmapvector/) describes preserving per-key value vectors in memory while retaining logical MAP semantics. It explicitly motivates avoiding conversions from storage flat maps into conventional maps or row-type workarounds. This is strong common ground for the talk's representation-to-execution argument. It is not evidence that CLP currently uses FlatMapVector, or that it directly represents CLP's polymorphic records and variable-length ERT groups.

### Hybrid FlatMap groups keys, not records by complete schema

The [Hybrid FlatMap article](https://velox-lib.io/blog/nimble-hybrid-flatmap/) describes groups of map keys, configured around keys read together, plus a default group for other keys. Group projection reduces stream overhead but may transfer companion keys; the client performs exact-key selection. It describes a serializer feature, with top-level map and whole-value projection restrictions, not a general limit on Nimble nested-file support. CLP's ERTs group records sharing an observed schema, so the two uses of “group” are distinct.

The article's description of default keys in schema metadata is not universal across newer code: [current serializer options](https://github.com/facebookincubator/velox/blob/a3746eb2647ba575751ebffa603c0012a5f518e2/velox/dwio/nimble/serializer/Options.h#L154) also document a per-block default-key-list mode without those default keys in the schema. Metadata-discovery claims must specify mode and scope.

### Encoded data can remain encoded through selection and transport

[StreamSlicer](https://velox-lib.io/blog/nimble-stream-slicing/) translates row ranges through nested metadata and slices encoding-aware streams. Some paths avoid constructing full vectors; compressed chunks may still require decompression, and unsupported native slices use a decode/re-encode fallback. This demonstrates that avoiding unnecessary materialization is shared ground. It does not establish arbitrary substring or CLP-template predicate evaluation on those streams.

### Selective and indexed reads already exist

The [Cluster Index article](https://velox-lib.io/blog/nimble-cluster-index/) describes a sorted-key index resolving row ranges, integration with Presto/Velox index joins, and a serving path projecting encoded streams. Its analytical and serving paths have different filtering and decoding behavior. The inspected [selective reader](https://github.com/facebookincubator/nimble/blob/acead744054eb006da753390ba80d3b6a29212ce/dwio/nimble/velox/selective/SelectiveNimbleReader.cpp) also handles scan filters and eligible lazy I/O. Do not contrast CLP search with an assumed full-scan-only Nimble baseline.

### Compression and extensibility are central, not incidental

Nimble documents recursive encodings and extensible selection policies in its [encoding guide](https://github.com/facebookincubator/nimble/blob/acead744054eb006da753390ba80d3b6a29212ce/dwio/nimble/docs/Encodings.md). The [new-encoding guide](https://github.com/facebookincubator/nimble/blob/acead744054eb006da753390ba80d3b6a29212ce/dwio/nimble/encodings/ADDING_NEW_ENCODING.md) connects encoding to selective reader interfaces. The [OpenZL integration article](https://velox-lib.io/blog/openzl-in-nimble-oss/) and [compressor implementation](https://github.com/facebookincubator/nimble/blob/acead744054eb006da753390ba80d3b6a29212ce/dwio/nimble/compression/OpenZLCompressor.h) establish structured compression work. The generic compression guide has older internal-codec descriptions; do not treat its codec table as the complete current feature inventory.

This review did not find documented equivalence to CLP's template dictionaries and template-aware search. That is a scoped research result, not proof that Meta lacks related internal work.

### Parallelism and metadata inspection

The [parallel encoding/decoding article](https://velox-lib.io/blog/nimble-parallel-encoding-decoding/) explains work scheduling across streams and eligible sibling fields with nested dependencies. The [NimbleDSL documentation](https://github.com/facebookincubator/nimble/blob/acead744054eb006da753390ba80d3b6a29212ce/dwio/nimble/docs/NimbleDSL.md) exposes schema trees, stream offsets, and statistics. CLP should not claim that only it exposes structure. Neither file-schema inspection nor archive metadata alone proves exact schema discovery for arbitrary filtered rows.

## Implications for the talk

1. Keep the main storyline and acknowledge the shared principle once: representation should remain useful through execution.
2. On the execution slide, a possible spoken acknowledgment is: “Meta's FlatMapVector work illustrates the same principle: preserve a useful data layout through execution. CLP applies that principle to evolving record schemas and template-based search.” This is proposed wording, not a claim of an existing integration.
3. Retain the concrete CLP mechanisms instead of broad claims about capabilities other formats lack. Distinguish observed-schema row groups from map-key groups.
4. Prepare a backup titled “Related design choices: CLP and Nimble,” covering grouping unit, encoded operations, and execution representation. Include confirmed features and unanswered questions; omit superiority rankings without comparable measurements.
5. Future engine-interface discussion can invite common work on path/type intent, projection, missing/null semantics, and metadata discovery across representations.
6. Do not publicly imply a partnership or roadmap commitment based on the user's interest in collaboration.

## Candidate collaboration discussions — hypotheses, not commitments

- **Encoding and template search:** investigate a CLP-style string-template encoding within Nimble's extensible framework, or reuse suitable Nimble/OpenZL encoding components for CLP streams. Preserve template IDs, variable boundaries, and selective predicate evaluation; a byte compressor alone does not provide the search interface.
- **Execution representation:** discuss what information should survive the scan boundary. FlatMapVector offers experience with preserving map semantics and per-key layout; CLP adds observed-schema groups and template predicates. Determine where existing vector encodings suffice before proposing new ones.
- **Metadata and projection interfaces:** compare path/type discovery, key enumeration, and filtering at file, batch, group, and arbitrary query-result scopes. Define which operations are metadata-only and which require execution.
- **Joint evaluation:** use common nested/polymorphic telemetry and varying schema/template diversity. Measure ingestion CPU/memory, compressed size, metadata size, bytes read, predicate work, materialization cost, and latency. Separate schema grouping, template encoding, and codec effects.

Useful questions for Nimble authors: How would they represent mixed types at one JSON path? Which selective-reader hooks could retain template predicates? How do schema/key metadata scopes differ across files, serializers, and batches? Which extension would be broadly reusable rather than workload-specific? These are discussion questions, not assertions of missing functionality.

## Historical timeline and attribution

Checked November 19, 2026 after the user clarified that CLP-S development began around 2022. That date is first-hand author history supplied by Jack; this review did not independently establish its start date from public commits.

- Original CLP: [OSDI 2021 paper](https://www.usenix.org/conference/osdi21/presentation/rodrigues), covering searchable compression for text logs.
- CLP-S development: around 2022, according to Jack.
- Nimble predecessor Alpha: described in section 3.3.2 of [Meta's CIDR 2023 paper](https://vldb.org/cidrdb/papers/2023/p77-chattopadhyay.pdf). The January 2023 paper already describes production deployment, so its development began earlier; the precise internal start date is not established.
- Nimble's public Git history starts with [initial commit 394d51c](https://github.com/facebookincubator/nimble/commit/394d51c), dated April 25, 2024. An import date is not an internal development start date.
- The [μSlope artifact v2](https://zenodo.org/records/11069606) lists publication April 25, 2024. This is one confirmed public artifact milestone, not necessarily the earliest disclosure.
- Meta's [May 22, 2024 announcement](https://engineering.fb.com/2024/05/22/data-infrastructure/composable-data-management-at-meta/) identifies Nimble as formerly Alpha and recently open sourced.
- CLP-S's research foundation is [μSlope, OSDI 2024](https://www.usenix.org/conference/osdi24/presentation/wang-rui), with proceedings dated July 10–12, 2024. It describes merged schema representation and grouping records into typed tables, rather than a recent response to Nimble's 2026 features.

Conclusion: CLP-S's user-reported 2022 start precedes Nimble's 2024 open-source announcement, but the public evidence does not establish that CLP-S predates Alpha/Nimble's internal development. Do not infer derivation or influence in either direction from these dates. Credit CLP-S's own research history explicitly; acknowledge related design principles without making them sound borrowed from later FlatMapVector work. Suggested wording: “We began developing CLP-S around 2022; its schema-grouped columnar design was presented as μSlope at OSDI 2024.”

### Author-confirmed independent development and Meta discussions

Jack subsequently confirmed firsthand that CLP-S was developed independently: he worked on it starting around 2022. He also reports that the team visited Meta around 2023 and spoke with its team. Both dates are approximate. This establishes CLP-S's independent origin from an author account; it does not establish Meta's precise development start date or the content or influence of the later discussions. Do not infer a formal partnership or joint design from the visit.

For presentation, prefer: “We began developing CLP-S independently around 2022; its schema-grouped columnar design was published as μSlope at OSDI 2024.” Related work can then be acknowledged as technical common ground. If mentioning the visit, retain the limited author-confirmed statement: “We also visited Meta and spoke with the team around 2023.” No strict priority claim is needed.

### Column streams versus compression frames

Jack clarified that independently addressable CLP-S column streams need not have one compression frame per column. Decompression can terminate before the end of a frame, and column encodings can have periodic restart points, such as every X rows for delta encoding (no exact interval specified). Comparisons with Nimble must therefore distinguish logical grouping, stream addressing, physical I/O, progressive frame decompression, column decoding from restart points, and materialization. Neither complete-frame decompression nor decoding all column values follows from accessing a stream. Conversely, encoding restart points do not automatically provide arbitrary compressed-byte seeking, and early decompression termination does not alone establish I/O savings. Compare the actual access path and stopping/restart mechanisms, not frame sizes alone.
