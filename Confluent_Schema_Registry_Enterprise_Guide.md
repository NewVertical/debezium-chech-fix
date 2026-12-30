# Confluent Schema Registry
## Enterprise data contracts, governance, Java integration and discovery

**Technical architecture and implementation guide | GovDiscovery**  
**Baseline:** Confluent Platform 7.9, self-managed Kafka on Kubernetes/OpenShift, Java 21.  
**Scope:** Avro-first event-driven architecture, with Protobuf and JSON Schema comparisons; independent dev/test/stage/prod environments and two production datacenters.  
**Edition note:** Core registry operations differ from licensed features such as Schema Linking, fine-grained authorization, broker-side schema ID validation and data-contract rules. Verify the installed edition, security plugins and patch level before enabling them. Cloud-specific packages and features do not automatically apply to self-managed Platform.

---

## Contents

1. [Architectural foundations](#1-architectural-foundations)
2. [Schema formats and modeling](#2-schema-formats-and-modeling)
3. [Subjects, namespaces, contexts and schema references](#3-subjects-namespaces-contexts-and-schema-references)
4. [Versioning and compatibility engineering](#4-versioning-and-compatibility-engineering)
5. [Enterprise data governance and data contracts](#5-enterprise-data-governance-and-data-contracts)
6. [Working with the REST API](#6-working-with-the-rest-api)
7. [Java: from contract to producer and consumer](#7-java-from-contract-to-producer-and-consumer)
8. [Automated interface adapters in Java](#8-automated-interface-adapters-in-java)
9. [Testing strategies](#9-testing-strategies)
10. [Schema-as-code and CI/CD](#10-schema-as-code-and-cicd)
11. [Multi-environment and multi-datacenter architecture](#11-multi-environment-and-multi-datacenter-architecture)
12. [Security and regulated workloads](#12-security-and-regulated-workloads)
13. [Operational reliability and troubleshooting](#13-operational-reliability-and-troubleshooting)
14. [Visualizing enterprise data objects and dependencies](#14-visualizing-enterprise-data-objects-and-dependencies)
15. [GovDiscovery: suggested reference architecture](#15-govdiscovery-suggested-reference-architecture)
16. [Implementation roadmap and exercises](#16-implementation-roadmap-and-exercises)
17. [Learn more and suggested next prompts](#17-learn-more-and-suggested-next-prompts)

---

# 1. Architectural foundations

## 1.1 What problem does Schema Registry solve?

Kafka provides a durable, partitioned log of records. It does not inherently require all record values to have a common structure. At the Kafka protocol level, a key and a value are bytes (or null). The applications that interpret those bytes must therefore share an understanding of their meaning, type, structure and evolution.

In an enterprise, this becomes a distributed interface-management problem. A source database, an Oracle CDC connector, a Java microservice, a Pega process, a MuleSoft integration, a Kafka Streams topology and a reporting platform may all encounter a common business event, without being deployed together.

Schema Registry is the **versioned technical contract repository** for that exchange. It can validate a schema registration against compatibility requirements, resolve a schema by ID, store references between schemas, and integrate with format-specific serializers and deserializers. It enables independently released applications to agree on a wire contract.

It is not, by itself:

- A message broker, schema-transformation engine for every message, or storage for event payloads.
- A system-of-record database, business glossary, master-data management platform or full enterprise data catalog.
- A complete lineage system: it knows declared schema references, not every application consuming or transforming the data.
- A proof of semantic correctness, authorization to access sensitive information, or consumer readiness.
- A governance committee or approval workflow.

A robust enterprise platform combines schema registration with source control, identity, catalog metadata, policy evaluation, release workflows and observability.

```mermaid
flowchart LR
    Git["Git: contract sources and policy"] --> CI["CI: validate, test, approve"]
    CI --> SR["Schema Registry"]
    SR --> Store["Kafka _schemas metadata log"]
    CI --> Artifacts["Versioned Java bindings and adapters"]
    Artifacts --> P["Producer / source adapter"]
    Artifacts --> C["Consumer / downstream adapter"]
    P -- lookup approved schema --> SR
    P -- encoded event --> K["Kafka topic"]
    K -- encoded event --> C
    C -- resolve writer schema --> SR
    SR --> D["Metadata discovery"]
    Git --> D
    K --> D
    D --> G["Enterprise catalog / lineage graph"]
```

## 1.2 Precise vocabulary

| Concept | Example | Scope / purpose |
|---|---|---|
| Domain | customer management | Business ownership boundary |
| Enterprise business object | Customer | Conceptual entity with governed meaning |
| Event type | CustomerRegistered | A fact that occurred in a business process |
| Kafka topic | `customer.registration.events.v1` | Stream, access, retention and partitioning boundary |
| Schema format | AVRO | Serialization and compatibility semantics |
| Record full name | `govdiscovery.customer.events.CustomerRegistered` | Format-level type identity (Avro) |
| Subject | `customer.registration.events.v1-value` | Schema evolution and compatibility boundary |
| Subject version | 2 | Position in this subject's history |
| Schema ID | 1042 | Registry-assigned lookup identifier within the relevant registry/context |
| Contract release | `1.2.0` | Your source/artifact semantic version |
| Context | `.` or `.customer` | Independently scoped subject names and schema IDs |
| Registry instance | `prod-east` | Deployment and authority boundary |
| Mapping version | `legacy-crm-to-customer@1.3.0` | Version of a transformation implementation |

Do not conflate these identities. A single schema ID can occur in multiple subjects; the same subject version number can correspond to different schema IDs in different registries. A Kafka topic is not a business object, a schema version is not a Maven artifact version, and a record's name is not necessarily its subject.

Illustrative inventory:

| Registry | Context | Subject | Version | ID | Contract release |
|---|---|---|---:|---:|---|
| dev | . | customer.registration.events.v1-value | 1 | 7 | 1.0.0 |
| stage | . | customer.registration.events.v1-value | 4 | 71 | 1.0.0 |
| prod-east | . | customer.registration.events.v1-value | 1 | 1042 | 1.0.0 |
| prod-east | . | customer.registration.events.v1-value | 2 | 1081 | 1.1.0 |
| prod-east | . | customer.recovery.events.v1-value | 1 | 1081 | 1.1.0 |

The numbers are illustrative. The authoritative mapping should be captured by a release ledger. A schema ID must not be treated as a portable business identifier.

## 1.3 What happens on the wire?

For Confluent Platform 7.9, the typical Avro record encoding is:

```text
byte offset:       0          1  2  3  4              5 ...
                  +----------+-----------------------+-----------------+
                  | 0x00     | Schema ID (int32 BE)  | Avro payload    |
                  +----------+-----------------------+-----------------+
```

For Protobuf, message indexes follow the ID and identify the message type within the schema before the serialized payload. JSON Schema serializers use the appropriate JSON payload encoding and Confluent framing. Use the supported serializer instead of hand-building this framing.

**Produce:** choose the subject → derive schema from the record → look up/register according to serializer policy → encode with the resolved schema ID → publish to Kafka.

**Consume:** read Kafka record → extract writer schema ID → find schema (usually through a local cache) → deserialize using the writer schema and, when appropriate, a compatible reader schema → apply business processing.

A null Kafka value (including a tombstone on a compacted topic) is deliberately distinct from an Avro record containing null-valued fields.

The registry is not consulted on every record in normal warm-cache operation. Cache misses and startup are different. A registry outage may affect new deployments, an uncached historical ID, or schema lookups after cache eviction, even while Kafka itself remains healthy.

## 1.4 Deployment model

Schema Registry is a separate HTTP service. In a self-managed installation it persists its metadata to Kafka, commonly a compacted internal topic named `_schemas`. Multiple registry instances serving the same registry cluster coordinate a primary for writes and maintain local state from the Kafka metadata log. Do not provision independently authoritative registries over the same metadata topic.

Deploy redundant registry pods across failure domains, use a stable HTTPS endpoint, ensure internal topic durability, and protect the service's own Kafka principal. For a Kubernetes deployment, this is a distinct workload from the brokers and KRaft controllers. Do not assume an instance is ready to resolve every ID merely because its HTTP socket has opened.

See [Confluent concepts](https://docs.confluent.io/platform/7.9/schema-registry/fundamentals/index.html), [wire format](https://docs.confluent.io/platform/7.9/schema-registry/fundamentals/serdes-develop/overview.html) and [configuration reference](https://docs.confluent.io/platform/7.9/schema-registry/installation/config.html).

# 2. Schema formats and modeling

## 2.1 Choose the serialization format intentionally

| Dimension | Avro | Protobuf | JSON Schema |
|---|---|---|---|
| Common representation | JSON schema definition; binary records | .proto IDL; binary messages | JSON documents and JSON validation |
| Java binding | Avro specific records or generic records | protoc-generated messages | POJOs or JSON tree |
| Evolution approach | Writer/reader schema resolution | Stable numeric field tags, presence and wire types | Allowed instance sets and constraints |
| Strong fit | Kafka-centric pipelines, CDC, replay | Polyglot APIs, established Protobuf ecosystems | External JSON integrations, human-readable contracts |
| Pitfall | Default vs nullability; alias behavior; decimal precision | Reusing field numbers; presence/unknown fields | Open vs closed content models; validator dialects |
| Governance preference | Default for many event platforms | Use where strong IDL ecosystem is valuable | Where JSON is already the integration boundary |

Prefer a per-domain standard plus documented exceptions. Do not convert every system to the same serialization format by mandate if the business and tooling costs outweigh the benefits.

### Avro: model a business fact

Create `src/main/avro/CustomerRegistered.avsc`:

```json
{
  "type": "record",
  "name": "CustomerRegistered",
  "namespace": "govdiscovery.customer.events",
  "doc": "Immutable fact: the source CRM accepted a new customer registration.",
  "fields": [
    {"name": "eventId", "type": "string", "doc": "Stable event identity."},
    {"name": "customerId", "type": "string", "doc": "Enterprise customer identifier."},
    {"name": "registeredAt", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "status", "type": {
      "type": "enum", "name": "RegistrationStatus",
      "symbols": ["PENDING", "APPROVED", "REJECTED", "UNKNOWN"],
      "default": "UNKNOWN"
    }},
    {"name": "sourceSystem", "type": ["null", "string"], "default": null}
  ]
}
```

This is the v2 schema used throughout the Java example. Version 1 is identical except it omits `sourceSystem`. The domain deliberately excludes names, email addresses, tax identifiers and other sensitive data that are unnecessary for the event's purpose.

Design choices:

- Use event identity independently of business-object identity. The customer may emit multiple events over time. An event retry must preserve its event ID rather than create a fresh business event.
- Set the Kafka record key to the customer ID if per-customer partition ordering is the intent. Ordering is per partition, not global.
- Use event timestamp semantics explicitly. Distinguish business occurrence time from ingestion and processing times. Store UTC instants, not ambiguous local-time strings.
- Money should use an approved exact representation (e.g., Avro decimal with explicit precision/scale and independent currency, or integer minor units with reviewed rounding policy). Do not represent financial values as binary floating point.
- A nullable field permits an explicit null; an Avro reader default supplies a value when an older writer schema did not contain that field. These mechanisms solve different problems.
- Enumerations are business decisions. A reader enum default is not permission to silently interpret a new status. Distinguish unrecognized, unknown, unavailable and withheld.
- Define a stable logical meaning, unit, sensitivity and authoritative system for meaningful fields. A contract with ten undocumented strings is not a strong contract.

### JSON Schema: same concept, different semantics

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "CustomerRegistered",
  "type": "object",
  "properties": {
    "eventId": {"type": "string", "minLength": 1},
    "customerId": {"type": "string", "minLength": 1},
    "registeredAt": {"type": "string", "format": "date-time"},
    "status": {"enum": ["PENDING", "APPROVED", "REJECTED", "UNKNOWN"]},
    "sourceSystem": {"type": ["string", "null"]}
  },
  "required": ["eventId", "customerId", "registeredAt", "status"],
  "additionalProperties": false
}
```

The closed content model is intentional here. With `additionalProperties:false`, adding a property can invalidate new messages against an older schema; open models have other evolution pitfalls. JSON Schema `default` is generally an annotation, not automatic insertion by a validator. Date-time format enforcement depends on the validator configuration. Confirm compatibility with the actual Confluent implementation, including the supported dialect.

### Protobuf: same concept, stable tags

```protobuf
syntax = "proto3";
package govdiscovery.customer.events;

import "google/protobuf/timestamp.proto";

message CustomerRegistered {
  string event_id = 1;
  string customer_id = 2;
  google.protobuf.Timestamp registered_at = 3;
  RegistrationStatus status = 4;
  optional string source_system = 5;
}

enum RegistrationStatus {
  REGISTRATION_STATUS_UNKNOWN = 0;
  PENDING = 1;
  APPROVED = 2;
  REJECTED = 3;
}
```

Reserve numbers and names of removed fields. Use explicit presence when distinguishing an unset scalar from a default value matters. Do not equate binary wire compatibility with semantic safety. Reusing a field number for a new meaning, for example, can cause silent corruption.

The formats are alternatives, not interchangeable encodings. The examples demonstrate equivalent business intent but are not a declaration of identical validation or conversion behavior.

## 2.2 Canonical data models: use bounded contexts

A common architectural temptation is to produce one enterprise-wide Customer object with every possible attribute. It grows into an oversized, slow-moving contract with shared ownership and large exposure of sensitive data.

Instead, model separate layers:

- **Conceptual:** Customer, Account, Registration, Address, Organization, Payment.
- **Logical domain:** customer identity, contact information, account ownership, onboarding status.
- **Physical contracts:** CustomerRegistered, CustomerContactChanged, AccountOpened, CustomerSnapshot.
- **Integration representations:** legacy CRM row, Pega case DTO, Mule API request, Oracle table or DB2 CDC event.
- **Mappings:** intentional transformations between physical representations.

Choose events by business fact, not by mirroring every database column. A database change event may be an appropriate raw ingestion contract, but it is not automatically a stable business event.

```mermaid
flowchart LR
    A["Legacy CRM database row"] -->|"anti-corruption adapter"| B["CustomerRegistered"]
    B --> C["Customer onboarding service"]
    B -->|"mapping"| D["Pega case request"]
    B -->|"projection"| E["Customer snapshot"]
    E --> F["Operational analytics"]
    G["Customer business object"] --- B
    G --- E
```

# 3. Subjects, namespaces, contexts and schema references

## 3.1 Subject naming strategy

| Strategy (Java class suffix) | Example value subject | Compatibility boundary | Use when |
|---|---|---|---|
| TopicNameStrategy (default) | customer.registration.events.v1-value | Topic key or value | One main event contract per topic |
| RecordNameStrategy | govdiscovery.customer.events.CustomerRegistered | Fully qualified type name across topics | The same event contract intentionally evolves together wherever published |
| TopicRecordNameStrategy | customer.registration.events.v1-govdiscovery.customer.events.CustomerRegistered | Topic and record type | Mixed events per topic with independent evolution scopes |

Full class names are under `io.confluent.kafka.serializers.subject`. Configure the client independently of any broker-side ID-validation configuration. Non-default strategies can also affect how Control Center associates topics and schemas; maintain explicit topic/contract mappings in the catalog.

Recommendation: default to TopicNameStrategy for simple streams, and use TopicRecordNameStrategy for intentional polymorphic streams. Choose RecordNameStrategy only when cross-topic contract coupling is deliberate. A topic that uses multiple event types is also a commitment to downstream routing and access design, not merely a setting.

A team standard might be:

```text
topic:        <domain>.<business-capability>.<stream-kind>.v<major>
value:        <topic>-value
key:          <topic>-key (only when a registry-backed key serializer is used)
record:       <organization>.<domain>.events.<EventName>
reference:    <organization>.<domain>.types.<TypeName>
contract ID:  urn:govdiscovery:contract:<domain>:<event>:v<major>
```

Use the major topic suffix for intentional breaking migrations, not every schema registration. A StringSerializer key does not automatically create a `-key` schema. Never infer every topic-to-subject binding from its name.

## 3.2 Reusable schema references

Suppose you need a shared `Money` record:

```json
{
  "type": "record",
  "name": "Money",
  "namespace": "govdiscovery.common.types",
  "fields": [
    {"name": "minorUnits", "type": "long"},
    {"name": "currencyCode", "type": "string"}
  ]
}
```

An `InvoiceIssued` schema could use its fully qualified Avro name as a field type. The Schema Registry API reference descriptor supplies three pieces of information:

```json
{
  "name": "govdiscovery.common.types.Money",
  "subject": "govdiscovery.common.types.Money",
  "version": 1
}
```

Register the leaf dependency first. The parent then points to this particular **subject version**, rather than an implied latest. For Protobuf, the reference name typically corresponds to an import path; for JSON Schema, a reference URI must match the schema's resolution strategy. See the format-specific guidance.

An update to Money does not magically change an already registered InvoiceIssued schema. The invoice contract owner must explicitly select the newer dependency, test and promote the parent. This creates an inspectable, versioned dependency graph.

### Governance rules for shared types

1. Reuse types with genuinely consistent semantics, such as approved currency amounts, not fields that merely have the same spelling.
2. Shared contracts need owners, independent release histories and deprecation windows.
3. Pin each reference's version. Store logical dependency releases in Git, then resolve them to environment-specific registry subject versions on promotion.
4. Reject unexpected cycles in the build-time dependency graph; recursive structures within a schema may be valid and require separate handling.
5. Track reverse dependencies before releasing a shared type or retiring a schema.
6. Avoid a global shared-type library that couples every domain's release cadence.

## 3.3 Contexts

A context is a logical sub-registry. `.` is the default. Named contexts can coexist with overlapping subject names and schema IDs. Context prefix syntax is documented in the [Schema Linking guide](https://docs.confluent.io/platform/7.9/schema-registry/schema-linking-cp.html).

Contexts can help with imports, proof-of-concept isolation, and replicated namespace management. They are not a substitute for isolated production infrastructure, network separation or independently enforced permissions. Always model registry identity *and* context when resolving schema IDs, and test context-aware client routing for the installed version.

# 4. Versioning and compatibility engineering

## 4.1 Reader/writer reasoning

Let W1 be the original writer schema and R2 the new reader schema. The question is directional:

- Backward: can R2 read W1?
- Forward: can R1 read W2?
- Full: both.
- Transitive: extend the comparison to all applicable earlier registered versions.

| Registry policy | New reader reads old writers | Old readers read new writer | Compared against |
|---|---|---|---|
| BACKWARD (default) | Yes | Not guaranteed | Previous version |
| BACKWARD_TRANSITIVE | Yes | Not guaranteed | All prior versions |
| FORWARD | Not guaranteed | Yes | Previous version |
| FORWARD_TRANSITIVE | Not guaranteed | Yes | All prior versions |
| FULL | Yes | Yes | Previous version |
| FULL_TRANSITIVE | Yes | Yes | All prior versions |
| NONE | Not guaranteed | Not guaranteed | No compatibility gate |

These are format-level guarantees for the checked schemas, not guarantees that application code is behaviorally correct. The registry checks the registered history and configured scope; unregistered readers and application-side schemas can be different.

### Recommended policy

- Long-retention topics, replayable streams, changelogs and most Avro events: prefer BACKWARD_TRANSITIVE with an explicit consumers-first contract release process.
- Multi-owner topics where producers and consumers cannot coordinate deployment: consider FULL_TRANSITIVE, if evolution constraints are acceptable.
- Protobuf: generally BACKWARD_TRANSITIVE is a sound starting point; validate field-tag and message-type changes.
- Forward-only policies: unusual in replay-oriented Kafka architectures.
- NONE: exception only; use a new versioned interface rather than relaxing production compatibility to slip through a breaking change.

## 4.2 Worked Avro example

| Change to v1 | Backward? | Forward? | Explanation |
|---|---|---|---|
| Add sourceSystem with union null/string and default null | Yes | Yes | New reader supplies default for old records; old reader ignores extra field |
| Add required region with no default | No | Yes | New reader cannot construct missing region from old records |
| Remove a required customerId field | Yes structurally | No | Old reader needs a field not written by new writer |
| Change a field int to long | Yes for usual Avro promotion | No generally | Old int reader cannot generally resolve long writer |
| Rename a field with an appropriate reader alias | Test; may support old writer to new reader | Not inherently | Old reader does not know a new alias |
| Add enum symbol | Yes if old symbols retained | Depends on old enum default | Old readers can fail on new symbols without a fallback |
| Change amount cents to amount dollars while keeping long | May pass | May pass | Identical types can contain a breaking semantic change |

All examples assume otherwise unchanged valid Avro schemas. Nested changes, references and logical types must be checked using the actual candidate and historical writer data.

A non-transitive trap:

```text
v1: field x:string (required)
v2: remove x
v3: add x:int with default 0

R2 can read W1 (x ignored).
R3 can read W2 (x defaults to 0).
R3 cannot correctly resolve W1's string x as an int.
```

BACKWARD may accept the incremental changes; BACKWARD_TRANSITIVE detects the historical incompatibility. This matters when Kafka consumers reset offsets, rebuild state stores or process archived records.

## 4.3 Choose release order

| Mode | Rollout strategy |
|---|---|
| BACKWARD | Prepare new readers before enabling new writers. Confirm retained history is readable. |
| BACKWARD_TRANSITIVE | Upgrade consumers first; validate replay of every supported historical version. |
| FORWARD | Old readers can accept new writers, but new readers may fail on historical data. Plan migration/retention before reader upgrade. |
| FULL / FULL_TRANSITIVE | Independently deploy format-compatible versions; still validate semantics and rollback. |
| Breaking migration | New contract/subject/topic where appropriate, explicit bridge, consumer cutover and retirement. |

For Kafka Streams, include input schemas, repartition/changelog schemas, persistent state, and state restoration in testing. A normal consumer reading one record successfully tells you little about the ability of a new Streams application to restore a multi-year state store.

## 4.4 Version policy: four distinct axes

| Axis | Example | Change trigger |
|---|---|---|
| Major stream/interface | v1 → v2 | Breaking semantic, keying, partitioning or format change |
| Registry subject version | 1 → 2 | New accepted schema definition in same subject |
| Git/artifact semantic version | 1.1.0 → 1.2.0 | Published interface artifact release |
| Mapping artifact version | 1.3.0 → 1.4.0 | Transformation code, rules, defaults or target change |

Use a Git release manifest tying these together with schema digest, metadata digest, references, commit, artifact coordinates and per-environment registrations. A hash recipe must explicitly define which schema representation, references, rule sets and metadata are included. Avro parsing canonical form alone is not enough to prove a contract's complete semantic identity: important defaults, docs or policy metadata may be excluded.

Enable Confluent schema normalization consistently if approved; it helps avoid some syntactic differences creating duplicate registrations, but is not a replacement for a reproducible release digest.

## 4.5 Breaking migrations

Example: moving a registration from an unqualified legacy customer code to an enterprise-scoped identifier. Even though both are strings, the identity semantics and key space may have changed.

```mermaid
flowchart LR
    P1["Existing producer"] --> T1["registration.events.v1"]
    T1 --> C1["Existing readers"]
    T1 --> A["Approved v1-to-v2 adapter"]
    A --> T2["registration.events.v2"]
    T2 --> C2["Migrated consumers"]
    P2["Later: authoritative v2 producer"] -.-> T2
```

1. Publish a v2 contract, mapping specification, risk assessment and retention/deprecation plan.
2. Build a bridge that preserves event identity and records source/target contract versions.
3. Backfill from retained data if required; reconcile counts, hashes or business totals using approved non-sensitive measures.
4. Prevent duplicate authoritative events when v2 production switches from bridge to the new producer. Use an explicit cutover boundary, idempotency and reconciliation.
5. Migrate consumers and confirm replay/rollback handling.
6. Freeze v1 production and retain historical decoding dependencies until all retention, archives, legal holds and consumer obligations are satisfied.

Do not delete old schemas, lower compatibility, or overwrite old IDs to simulate a rollback. Roll application deployments back only after confirming old readers can process newly emitted messages. An already published event cannot be unsent.

See [Schema evolution and compatibility](https://docs.confluent.io/platform/7.9/schema-registry/fundamentals/schema-evolution.html), [Avro specification](https://avro.apache.org/docs/1.11.4/specification/), [Protobuf language guide](https://protobuf.dev/programming-guides/proto3/), and [JSON Schema reference](https://json-schema.org/understanding-json-schema/).

# 5. Enterprise data governance and data contracts

## 5.1 Governance is a control plane, not a one-time review

An effective enterprise governance model must answer these questions continuously:

- Who has authority to change the definition of an enterprise object?
- Which system is authoritative for each attribute, and which representations are derived?
- Who publishes, consumes and transforms it?
- What identity, classification, retention, legal purpose and quality requirements apply?
- What is the intended meaning of a change, and who could be impacted?
- Can the organization reconstruct why a contract was approved and what was actually deployed?

Schema Registry establishes the structure and evolution control plane. An enterprise governance service extends it with decision records and metadata. The following operating model is recommended for regulated, multi-team organizations; exact legal/privacy requirements must be established with the organization's compliance and records-management functions.

### Federated governance

| Role | Accountable responsibilities |
|---|---|
| Enterprise data architecture | Naming, domain boundaries, data-object definitions, technical standards, cross-domain disputes |
| Domain data owner | Authoritative definition, acceptable purpose, major changes, consumer commitments |
| Data steward | Glossary, classifications, quality rules, metadata completeness, review requests |
| Producer team | Event truthfulness, source implementation, publishing SLOs, regression tests |
| Consumer team | Register dependencies and reader versions; verify consumer behavior and migrate |
| Platform team | Registry, Kafka, CI/CD, availability, security interfaces, monitoring |
| Security/privacy/records team | Data classification, access, approved retention, audit controls |
| Release manager | Controlled deployment and evidence, gated production registration |

Central guardrails should not require a central engineer to write every schema. Domain teams own their business contracts; platform automation enforces the same baseline of standards at scale.

## 5.2 Contract lifecycle and approvals

```mermaid
stateDiagram-v2
    [*] --> Draft
    Draft --> Review: submit schema and intent
    Review --> Draft: remediation required
    Review --> Approved: policy and owner approvals
    Approved --> Released: CI promotes immutable release
    Released --> Active: consumers and producers verified
    Active --> Deprecated: replacement and sunset plan
    Deprecated --> Retired: verified obligations satisfied
    Active --> Review: propose a new release, not edit history
    Retired --> [*]
```

Treat these states as lifecycle of governed releases, not mutable schema content. Preserve the original approved artifact.

### Minimum governance metadata (Git manifest)

```yaml
apiVersion: govdiscovery/v1
kind: DataContract
# Organization-defined manifest; this is not a native Confluent object.
metadata:
  id: urn:govdiscovery:contract:customer:customer-registered:v1
  release: 1.1.0
  domain: customer
  owner: customer-domain-team
  steward: customer-data-steward
  lifecycle: approved
  classification: INTERNAL
  approvedPurpose:
    - customer-onboarding
  reviewers:
    - customer-domain-owner
    - enterprise-data-steward
spec:
  format: AVRO
  schemaFile: src/main/avro/CustomerRegistered.avsc
  recordName: govdiscovery.customer.events.CustomerRegistered
  topic: customer.registration.events.v1
  subjectStrategy: TopicNameStrategy
  valueSubject: customer.registration.events.v1-value
  compatibility: BACKWARD_TRANSITIVE
  key:
    serializer: STRING
    meaning: enterprise-customer-id
  authoritativeSource: crm
  businessObject: urn:govdiscovery:object:customer
  referenceReleases: []
  fieldCatalog:
    customerId:
      glossaryTerm: urn:govdiscovery:term:enterprise-customer-id
      classification: INTERNAL
      semanticType: CustomerIdentifier
      source: crm.enterprise_customer_id
    registeredAt:
      glossaryTerm: urn:govdiscovery:term:registration-effective-time
      timezone: UTC
      meaning: source CRM accepted registration
    sourceSystem:
      nullable: true
      meaning: source application identifier when known
  quality:
    eventId: [non-blank, stable-across-retries]
    customerId: [non-blank, approved-identifier]
  delivery:
    ordering: per-customer-id
    deduplicationKey: eventId
  retention:
    policyRef: RETENTION-CUSTOMER-EVENTS
  change:
    type: additive
    summary: Add optional sourceSystem field
    impactReview: ADR-0142
```

Include contact/ownership identities via governed group references, not personal contact details that become stale. The catalog should validate these IDs and expose the authoritative policy document. Avoid embedding personal information, credentials, production sample values, or secret paths in schema descriptions or metadata.

### A governance checklist for each proposed change

- [ ] Schema parses and references resolve to approved releases.
- [ ] Naming, field semantics, business object and authoritative source are clear.
- [ ] Field classifications and downstream exposure reviewed.
- [ ] Compatibility mode remains approved; candidate is compatible with required history.
- [ ] Actual semantic changes (e.g., amount unit, ID scope, meaning of status) reviewed.
- [ ] Producer and consumer impact graph evaluated; owners notified.
- [ ] Mappings, validation and specific reader artifacts updated where needed.
- [ ] Replay, rolling upgrade, rollback and failure-mode tests passed.
- [ ] Required change approval and evidence committed.
- [ ] Topic access, retention and partitioning reviewed separately.
- [ ] Target environment registration and verified deployment recorded.

## 5.3 Structural, semantic, operational and policy contracts

| Layer | Example | Enforcement |
|---|---|---|
| Structure | customerId is a string | Avro/Protobuf/JSON Schema + registry compatibility |
| Semantic meaning | CustomerId is globally scoped, never reused | Glossary, reviewed mapper and business validation |
| Data quality | nonblank ID; allowed state transition | Application validation, supported rule executors, quality monitoring |
| Security | sensitive attributes restricted to authorized purpose | Data classification, access control, encryption, filtering |
| Operational | freshness, delivery, ordering, availability | Producer telemetry, stream infrastructure, consumer lag |
| Evolution | supported reader history, deprecation and migration plan | Registry policy plus CI and release governance |

A validation rule must not assume that a syntactically valid event is true. Establish quality checks against trusted references, lifecycle rules, duplicate detection and reconciliation at the right service boundary. Do not introduce a network lookup in every serializer call merely to enforce a cross-system business rule.

## 5.4 Native Confluent data-contract features (licensed)

On supported Platform editions and versions, a registered schema can carry metadata and rule sets in addition to its physical definition. The rules can contain validation or transformation expressions using supported executors, such as CEL or JSONata, or custom Java rule implementations.

The following is a registration **payload fragment**, which must be merged with a valid `schema` string, `schemaType` and any references:

```json
{
  "metadata": {
    "properties": {
      "contractId": "urn:govdiscovery:contract:customer:customer-registered:v1",
      "owner": "customer-domain-team",
      "classification": "INTERNAL",
      "release": "1.1.0"
    },
    "tags": {
      "govdiscovery.customer.events.CustomerRegistered.customerId": ["IDENTIFIER"]
    }
  },
  "ruleSet": {
    "domainRules": [
      {
        "name": "nonBlankEventIdentity",
        "kind": "CONDITION",
        "mode": "WRITE",
        "type": "CEL",
        "expr": "size(message.eventId) > 0 && size(message.customerId) > 0",
        "onFailure": "ERROR"
      }
    ]
  }
}
```

This checks nonempty strings, not whitespace-only values or complete identity validity; the adapter example performs stronger application validation. Verify tag path syntax, rule evaluation and selection against the installed clients. A tag is descriptive; the label IDENTIFIER does not itself encrypt or deny access.

Consider richer migration rules for deliberate up/down conversion in a controlled contract evolution policy. Some transformations lose information, making downgrade impossible. Require test fixtures and governance approval, particularly when rules make a structurally incompatible migration usable by specific cooperating clients.

For supported Java applications, use the matching `io.confluent:kafka-schema-rules` dependency and configure supported executors/actions per the 7.9 data-contract documentation. Test how the client selects the schema including metadata/rules (e.g., deliberately configured latest-with-metadata selection where appropriate); a generated class's schema alone does not necessarily address a richer registered contract. Do not silently change production from exact-schema lookup to unbounded latest selection.

**Important limits:** rule execution is client/tool dependent, not a universal broker function. Rules on referenced schemas are not automatically executed just because a parent references them. Some processing engines do not execute these rules. A producer using ByteArraySerializer can bypass the rule engine. Even optional broker-side schema ID validation checks framing/registration identity rather than full payload quality. Use explicit adapters and downstream validation where necessary.

See [7.9 data contract support, rule modes and requirements](https://docs.confluent.io/platform/7.9/schema-registry/fundamentals/data-contracts.html).

## 5.5 Governance metrics

| Measure | How to calculate | Why |
|---|---|---|
| Ownership completeness | Active contracts with current owner / active contracts | Route change decisions |
| Classified-field coverage | Classified governed fields / governed fields | Identify gaps in review |
| Unmanaged publish paths | Observed producer/subject pairs absent from approved ledger | Detect bypass and drift |
| Compatibility failures | Rejected changes per domain and time window | Understand evolution friction |
| Orphaned consumers | Consumer dependencies without team owner | Identify release/retirement risk |
| Mapping coverage | Required mappings approved and tested / required mappings | Reduce integration ambiguity |
| Deprecation age | Days after planned retirement date still in use | Manage technical debt |
| Lineage confidence | Verified edges / relevant inventory; distinguish declared and observed | Do not overstate completeness |

A metric should generate an action, not become a vanity dashboard. Report missing or stale metadata separately from confirmed absence.

# 6. Working with the REST API

The Schema Registry REST API is the most portable interface for inventory, promotion and dependency discovery. The examples assume the default context and an isolated local lab with an HTTP registry at port 8081. Use authenticated HTTPS and the approved credentials mechanism in real environments.

```bash
export SR=http://localhost:8081
export TOPIC=customer.registration.events.v1
export SUBJECT="$TOPIC-value"
# In examples, the subject contains only URL-safe characters.
# Real tooling must percent-encode path segments and support contexts.
```

## 6.1 Inventory and effective policy

```bash
curl --fail-with-body -sS "$SR/subjects" | jq .
curl --fail-with-body -sS "$SR/subjects/$SUBJECT/versions" | jq .
curl --fail-with-body -sS "$SR/subjects/$SUBJECT/versions/latest" | jq .
curl --fail-with-body -sS "$SR/config/$SUBJECT?defaultToGlobal=true" | jq .
curl --fail-with-body -sS "$SR/config" | jq .
curl --fail-with-body -sS "$SR/mode" | jq .
```

## 6.2 Register and check the initial contract

Create v1 from the v2 file shown earlier:

```bash
mkdir -p target/contracts
jq '.fields |= map(select(.name != "sourceSystem"))' \
    src/main/avro/CustomerRegistered.avsc > target/contracts/v1.avsc

jq -n --rawfile schema target/contracts/v1.avsc \
  '{schemaType:"AVRO",schema:$schema}' > target/contracts/v1.json
jq -n --rawfile schema src/main/avro/CustomerRegistered.avsc \
  '{schemaType:"AVRO",schema:$schema}' > target/contracts/v2.json

# Lab initialization only. A production policy change needs separate approval.
curl --fail-with-body -sS -X PUT \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  -d '{"compatibility":"BACKWARD_TRANSITIVE"}' "$SR/config/$SUBJECT"

curl --fail-with-body -sS -X POST \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data-binary @target/contracts/v1.json \
  "$SR/subjects/$SUBJECT/versions?normalize=true" | jq .
```

The schema body must be a JSON string containing the format definition, not a nested raw schema object in the outer registration request. The response includes an ID; look up the exact subject/version separately.

## 6.3 Validate v2 before registering

```bash
set -euo pipefail
curl --fail-with-body -sS -X POST \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data-binary @target/contracts/v2.json \
  "$SR/compatibility/subjects/$SUBJECT/versions?verbose=true" \
  | jq -e '.is_compatible == true' >/dev/null

curl --fail-with-body -sS -X POST \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data-binary @target/contracts/v2.json \
  "$SR/subjects/$SUBJECT/versions?normalize=true" | jq .

# Exact subject lookup (POST without /versions is a lookup, not creation).
curl --fail-with-body -sS -X POST \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data-binary @target/contracts/v2.json \
  "$SR/subjects/$SUBJECT?normalize=true" | jq .
```

Compatibility endpoint success (HTTP 200) does not imply compatibility; inspect the boolean. First registration of a new subject has no history; branch on the specifically verified missing-subject condition, not arbitrary HTTP errors. No compatibility endpoint creates a schema. Registration itself remains the final arbitration gate if concurrent changes occur. Serialize promotions per subject and reconcile the actual registered version.

## 6.4 Work with references

Assume the Money definition from section 3 is saved as `Money.avsc` and a parent definition as `InvoiceIssued.avsc`:

```json
{
  "type": "record",
  "name": "InvoiceIssued",
  "namespace": "govdiscovery.billing.events",
  "fields": [
    {"name": "invoiceId", "type": "string"},
    {"name": "total", "type": "govdiscovery.common.types.Money"}
  ]
}
```

```bash
jq -n --rawfile schema Money.avsc \
  '{schemaType:"AVRO",schema:$schema}' > target/contracts/money.json
curl --fail-with-body -sS -X POST \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data-binary @target/contracts/money.json \
  "$SR/subjects/govdiscovery.common.types.Money/versions"

# Resolve the exact approved schema to this registry's assigned version.
money_version=$(curl --fail-with-body -sS -X POST \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data-binary @target/contracts/money.json \
  "$SR/subjects/govdiscovery.common.types.Money" | jq -er '.version')

jq -n --rawfile schema InvoiceIssued.avsc --argjson ver "$money_version" \
  '{schemaType:"AVRO",schema:$schema,references:[
    {name:"govdiscovery.common.types.Money",
     subject:"govdiscovery.common.types.Money",version:$ver}]}' \
  > target/contracts/invoice.json

curl --fail-with-body -sS -X POST \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data-binary @target/contracts/invoice.json \
  "$SR/subjects/billing.invoice.events.v1-value/versions"
```

Runtime serialization for schemas with external references requires handling reference-aware schema construction and subject selection; the standalone Avro registration lab in section 7 intentionally has no external dependencies. For the reference-based producer, test registration/lookup identity and actual serialization using supported reference mechanisms (for example, the explicitly registered union pattern if modeling multiple event types) instead of assuming an inlined generated class matches an external-reference registration.

## 6.5 Dependency and error APIs

| API | Purpose |
|---|---|
| GET /subjects | Enumerate active subjects within applicable registry scope |
| GET /subjects/{subject}/versions | List versions |
| GET /subjects/{subject}/versions/{version} | Exact version metadata, schema, references |
| GET /schemas/ids/{id} | Resolve definition by ID |
| GET /schemas/ids/{id}/versions | Find subject/version pairs associated with ID |
| GET /subjects/{subject}/versions/{version}/referencedby | Find IDs of schemas referencing this version |
| POST /compatibility/subjects/{subject}/versions | Test according to applicable compatibility policy |
| POST /subjects/{subject} | Retrieve exact matching schema registration |
| POST /subjects/{subject}/versions | Register candidate |
| GET /config/{subject}?defaultToGlobal=true | Inspect effective compatibility configuration |
| GET /contexts | Discover contexts |
| GET /mode | Inspect registry mode (subject-level mode APIs also exist) |

The reverse-reference endpoint returns IDs, so expand those IDs into subject/version pairs before assigning dependency edges. Be explicit about context for ID lookups and subject listings.

| Symptom / result | Investigation |
|---|---|
| 40401 | Subject absent or wrong subject naming/context; check authorization separately |
| 40402 | Version not present |
| 40403 | Schema ID/definition absent; especially investigate wrong registry context and replication |
| HTTP 409 | Incompatible registration; inspect actual candidate and policy |
| HTTP 422 | Invalid input/schema or API parameter; check response error code |
| HTTP 401/403 | Authentication, authorization, identity or certificate issues |
| Timeout / 5xx | Service reachability, primary, backing Kafka, TLS, retry with bounded backoff |

Never use a 404 from one environment to assume deletion in another. Distinguish missing schema from a permission-denied inventory and a transient failure. For a catalog crawl, do not convert partial failures into deleted contracts.

See [Confluent Platform 7.9 REST API reference](https://docs.confluent.io/platform/7.9/schema-registry/develop/api.html).

# 7. Java: from contract to producer and consumer

## 7.1 Reproducible development project

The examples are designed as Maven/Java 21 snippets using the v2 Avro file from section 2. Pin and update the versions through organizational dependency management; 7.9.0 below is an illustrative baseline, not a recommendation to run the initial release or a claim that it is the latest security patch. Align tested client/serializer/Avro versions with approved Confluent Platform compatibility guidance.

```text
customer-events-example/
  pom.xml
  src/main/avro/CustomerRegistered.avsc
  src/main/java/govdiscovery/example/
    KafkaConfig.java
    PublishCustomer.java
    ReadCustomers.java
    LegacyRegistration.java
    CanonicalRegistration.java
    RegistrationMapper.java
    LegacyAdapter.java
  src/test/java/govdiscovery/example/
    RegistrationMapperTest.java
  target/generated-sources/avro/...
```

`pom.xml`:

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
           https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>
  <groupId>govdiscovery</groupId>
  <artifactId>customer-events-example</artifactId>
  <version>1.1.0</version>
  <properties>
    <maven.compiler.release>21</maven.compiler.release>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    <confluent.version>7.9.0</confluent.version>
    <kafka.version>3.9.0</kafka.version>
    <avro.version>1.11.4</avro.version>
    <mapstruct.version>1.6.3</mapstruct.version>
    <junit.version>5.11.4</junit.version>
  </properties>
  <repositories>
    <repository>
      <id>confluent</id>
      <url>https://packages.confluent.io/maven/</url>
    </repository>
  </repositories>
  <pluginRepositories>
    <pluginRepository>
      <id>confluent-plugins</id>
      <url>https://packages.confluent.io/maven/</url>
    </pluginRepository>
  </pluginRepositories>
  <dependencies>
    <dependency>
      <groupId>org.apache.kafka</groupId>
      <artifactId>kafka-clients</artifactId>
      <version>${kafka.version}</version>
    </dependency>
    <dependency>
      <groupId>io.confluent</groupId>
      <artifactId>kafka-avro-serializer</artifactId>
      <version>${confluent.version}</version>
    </dependency>
    <dependency>
      <groupId>org.apache.avro</groupId>
      <artifactId>avro</artifactId>
      <version>${avro.version}</version>
    </dependency>
    <dependency>
      <groupId>org.mapstruct</groupId>
      <artifactId>mapstruct</artifactId>
      <version>${mapstruct.version}</version>
    </dependency>
    <dependency>
      <groupId>org.junit.jupiter</groupId>
      <artifactId>junit-jupiter</artifactId>
      <version>${junit.version}</version>
      <scope>test</scope>
    </dependency>
  </dependencies>
  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.avro</groupId>
        <artifactId>avro-maven-plugin</artifactId>
        <version>${avro.version}</version>
        <executions>
          <execution>
            <phase>generate-sources</phase>
            <goals><goal>schema</goal></goals>
            <configuration>
              <stringType>String</stringType>
            </configuration>
          </execution>
        </executions>
      </plugin>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-compiler-plugin</artifactId>
        <version>3.13.0</version>
        <configuration>
          <release>${maven.compiler.release}</release>
          <annotationProcessorPaths>
            <path>
              <groupId>org.mapstruct</groupId>
              <artifactId>mapstruct-processor</artifactId>
              <version>${mapstruct.version}</version>
            </path>
          </annotationProcessorPaths>
        </configuration>
      </plugin>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-surefire-plugin</artifactId>
        <version>3.5.2</version>
      </plugin>
      <plugin>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-schema-registry-maven-plugin</artifactId>
        <version>${confluent.version}</version>
        <configuration>
          <schemaRegistryUrls>
            <param>${env.SCHEMA_REGISTRY_URL}</param>
          </schemaRegistryUrls>
          <subjects>
            <customer.registration.events.v1-value>
              ${project.basedir}/src/main/avro/CustomerRegistered.avsc
            </customer.registration.events.v1-value>
          </subjects>
        </configuration>
      </plugin>
    </plugins>
  </build>
</project>
```

```bash
# Fedora developer workstation, if prerequisites are not installed:
sudo dnf install java-21-openjdk-devel maven jq
mvn clean test
```

Use the organization's Maven mirror and checksum controls. The Avro plugin generates Java bindings from pinned source files; MapStruct (an independent annotation processor) implements typed field mappers at compile time. Production contract bindings are usually built in a dedicated artifact module rather than each application compiling its own schema independently.

### Lab prerequisites

A running Kafka cluster and 7.9 Schema Registry with the lab topic configured. Create topic using your existing Kafka installation if needed:

```bash
kafka-topics --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic customer.registration.events.v1 \
  --partitions 3 --replication-factor 1
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export SCHEMA_REGISTRY_URL=http://localhost:8081
```

Replication factor 1 is **lab only**. Register both schemas via section 6 before running the v2 producer.

## 7.2 Runtime configuration (plain local lab)

`KafkaConfig.java`:

```java
package govdiscovery.example;

import java.util.Properties;

public final class KafkaConfig {
    private KafkaConfig() {}

    public static Properties base() {
        var p = new Properties();
        p.put("bootstrap.servers", env("KAFKA_BOOTSTRAP_SERVERS"));
        p.put("schema.registry.url", env("SCHEMA_REGISTRY_URL"));
        return p;
    }

    public static String env(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank())
            throw new IllegalStateException("Missing setting: " + key);
        return value;
    }
}
```

This is explicitly lab configuration. In a secured environment, add separate broker and registry authentication/TLS configuration from your secret manager and ensure endpoint identification remains enabled. Relevant properties are discussed in section 12.

## 7.3 Producer using generated Avro bindings

`PublishCustomer.java`:

```java
package govdiscovery.example;

import govdiscovery.customer.events.CustomerRegistered;
import govdiscovery.customer.events.RegistrationStatus;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import java.time.Instant;

public final class PublishCustomer {
    public static final String TOPIC = "customer.registration.events.v1";

    public static void main(String[] args) throws Exception {
        var p = KafkaConfig.base();
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", KafkaAvroSerializer.class.getName());
        p.put("auto.register.schemas", false);
        p.put("use.latest.version", false);
        p.put("normalize.schemas", true);
        p.put("avro.remove.java.properties", true);
        p.put("acks", "all");
        p.put("enable.idempotence", true);

        // Synthetic demonstration. A real eventId comes from the durable
        // source transaction/outbox, not a new value on each retry.
        var event = CustomerRegistered.newBuilder()
            .setEventId("evt-demo-0001")
            .setCustomerId("cust-demo-42")
            .setRegisteredAt(Instant.parse("2026-01-20T12:30:00Z"))
            .setStatus(RegistrationStatus.PENDING)
            .setSourceSystem("legacy-crm")
            .build();

        try (var producer = new KafkaProducer<String, CustomerRegistered>(p)) {
            var result = producer.send(
                new ProducerRecord<>(TOPIC, event.getCustomerId(), event)
            ).get(); // synchronous acknowledgement in this tiny lab
            System.out.printf("published partition=%d offset=%d%n",
                result.partition(), result.offset());
        }
    }
}
```

The production-worthy part is the controlled serializer configuration, not the synchronous demo. Batch/asynchronous production with bounded timeouts, failure handling, backpressure and delivery observability is desirable. Use an outbox pattern for a database-origin event when an atomic database write and reliable publication are required. Kafka producer idempotence alone does not eliminate duplicates across application restarts or repeated source transactions.

Typical configuration choices:

| Property | Recommended use |
|---|---|
| auto.register.schemas=false | Runtime producers read approved schemas; CI registers |
| use.latest.version=false | Prefer exact schema lookup for reproducible bindings |
| latest.compatibility.strict=true | Keep strict checks when deliberately selecting latest |
| normalize.schemas=true | When using the same normalization policy across registration and clients |
| avro.remove.java.properties=true | Avoid generated Java-only schema properties causing lookup/evolution discrepancies |
| value.subject.name.strategy | Explicitly set strategy if deviating from TopicNameStrategy |
| specific.avro.reader=true | Consumers expect generated Avro classes |

Avoid keeping `auto.register.schemas=true` and broad subject-write privileges in production just to make deployments succeed. If exact lookup fails, compare the generated schema, references, metadata and normalization configuration with the approved registration; do not automatically register a different schema.

## 7.4 Consumer using generated bindings

`ReadCustomers.java`:

```java
package govdiscovery.example;

import govdiscovery.customer.events.CustomerRegistered;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.List;

public final class ReadCustomers {
    public static void main(String[] args) {
        var p = KafkaConfig.base();
        p.put("group.id", "customer-projection-lab");
        p.put("key.deserializer", StringDeserializer.class.getName());
        p.put("value.deserializer", KafkaAvroDeserializer.class.getName());
        p.put("specific.avro.reader", true);
        p.put("enable.auto.commit", false);
        p.put("auto.offset.reset", "earliest");

        try (var consumer = new KafkaConsumer<String, CustomerRegistered>(p)) {
            consumer.subscribe(List.of(PublishCustomer.TOPIC));
            while (!Thread.currentThread().isInterrupted()) {
                var records = consumer.poll(Duration.ofMillis(500));
                for (var record : records) {
                    if (record.value() == null) {
                        // Define tombstone behavior explicitly for the stream.
                        throw new IllegalStateException("Unexpected tombstone");
                    }
                    applyProjection(record.value());
                }
                if (!records.isEmpty()) consumer.commitSync();
            }
        }
    }

    static void applyProjection(CustomerRegistered event) {
        // Lab only. Real handler uses durable idempotent transaction keyed by eventId.
        System.out.printf("registration event status=%s%n", event.getStatus());
    }
}
```

The v2 generated reader can resolve old v1 records and obtain a null sourceSystem. An old compatible reader may ignore fields not used by that version. In real applications, commit offsets only after the processing result has durably succeeded, handle rebalance and shutdown, and avoid logging sensitive identifiers. If one record fails in a polled batch, replayed earlier records must not repeat irreversible effects.

Do not catch a deserialization failure, commit and continue without an explicit failure policy. Failure may occur before the application has a deserialized value. Use a framework error-handling deserializer or a controlled raw-byte recovery consumer to preserve source coordinates and route a redacted, access-controlled failure record. Retry transient registry failures; quarantine malformed records; alert on unknown IDs or policy violations. Secure DLTs and use their own approved schemas where appropriate.

### Running the lab

```bash
mvn clean test package
# Build a runtime classpath using the dependency plugin (may require network).
mvn dependency:build-classpath -Dmdep.outputFile=target/classpath.txt
java -cp "target/classes:$(cat target/classpath.txt)" govdiscovery.example.PublishCustomer
java -cp "target/classes:$(cat target/classpath.txt)" govdiscovery.example.ReadCustomers
```

### Specific versus generic records

A domain application should usually consume `CustomerRegistered` as a generated specific class. Generic records are powerful for schema discovery utilities, bridges and controlled transformations:

```java
import org.apache.avro.generic.GenericRecord;
// Configure specific.avro.reader=false for a generic Avro consumer:
GenericRecord value = record.value(); // record typed ConsumerRecord<String, GenericRecord>
String eventId = value.get("eventId").toString();
String fullName = value.getSchema().getFullName();
```

A generic record can expose the schema and data at runtime, but you still need explicit validation, a supported mapping, and type checks. Never treat `toString()` on arbitrary Avro values as a safe universal conversion. For production logs, prefer approved metrics and identifiers or non-sensitive metadata.

### Direct Schema Registry Java client

For catalog services or deployment validation, the supported client can retrieve a particular subject version:

```java
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;

try (var client = new CachedSchemaRegistryClient(
        System.getenv("SCHEMA_REGISTRY_URL"), 1000)) {
    var metadata = client.getSchemaMetadata(
        "customer.registration.events.v1-value", 2);
    System.out.println("id=" + metadata.getId() +
                       " version=" + metadata.getVersion());
    // getSchema(), getSchemaType() and references as needed.
}
```

Supply the security configuration and schema providers needed by your use case. Share/reuse clients instead of constructing one per message. The REST approach is often preferable for interoperable discovery and preserving the registry's raw schema response and metadata verbatim.

### Spring Boot integration option

The same Avro bindings and adapter should be independent of Spring. Bind environment configuration to the framework's Kafka factory. Example properties for a lab:

```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS}
    properties:
      schema.registry.url: ${SCHEMA_REGISTRY_URL}
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
      properties:
        auto.register.schemas: false
        use.latest.version: false
        normalize.schemas: true
        avro.remove.java.properties: true
    consumer:
      group-id: customer-projection
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: io.confluent.kafka.serializers.KafkaAvroDeserializer
      auto-offset-reset: earliest
      enable-auto-commit: false
      properties:
        specific.avro.reader: true
    listener:
      ack-mode: record
```

Use `KafkaTemplate<String, CustomerRegistered>` for publishing, `@KafkaListener` for consuming, and a tested Spring Kafka error handler with a controlled retry/DLT policy (including deserialization failures). Pin compatible Spring Boot/Spring Kafka dependencies separately and configure transactions or idempotent write patterns based on the effect being performed. Do not conflate listener acknowledgement with atomicity of external systems.

See [Avro Java serializers](https://docs.confluent.io/platform/7.9/schema-registry/fundamentals/serdes-develop/serdes-avro.html), [Schema Registry Maven plugin](https://docs.confluent.io/platform/7.9/schema-registry/develop/maven-plugin.html) and [Spring for Apache Kafka](https://docs.spring.io/spring-kafka/reference/).

# 8. Automated interface adapters in Java

## 8.1 What can actually be generated?

Schema generation, binding generation, and integration adapter generation are different jobs.

| Artifact | Automation potential | Human decisions |
|---|---|---|
| Generated Avro/Protobuf class | Very high | Schema and build settings |
| Registry client boilerplate | High | Identity, endpoint, security |
| Mapper interface | High from approved mapping plan | Meaning of each relationship |
| Field-copy implementation | High (e.g., MapStruct) | Type compatibility and transformation rules |
| Crosswalk / enrichment | Medium | Source of truth, lookup failures, consistency |
| Domain validation | Medium | Business constraints and failure behavior |
| Delivery / retry policy | Medium | Idempotency, side effects, retention |
| End-to-end tests | High for fixtures and scaffold | Correct expected values and business scenarios |

The registry alone cannot derive the correct mapping between two unrelated schemas. Two properties called customerNumber may refer to a CRM-local row ID and a legal enterprise identity, and a field called amount can use different units. A generator that maps by matching names can compile and still corrupt enterprise data.

Think of adapters as a **compiler pipeline for governed integrations**:

```mermaid
flowchart TD
    C["Contract sources + pinned references"] --> P["Parse source and target type models"]
    M["Reviewed mapping manifest"] --> V["Validate mapping plan"]
    P --> V
    V --> G["Generate typed bindings and mapper interface"]
    G --> J["Java compiler + MapStruct processor"]
    J --> T["Contract, mapping, replay and integration tests"]
    T --> A["Signed / versioned adapter artifact"]
    A --> D["Deploy in application / connector-side service"]
    A --> L["Catalog: exact mapping lineage"]
```

## 8.2 Organize a Java multi-module repository

```text
enterprise-contracts/
  pom.xml
  common-types/                 # pinned shared schemas
  customer-contracts/           # Avro bindings + manifest; publishes JAR
  billing-contracts/
  contract-model/               # format-independent intermediate model
  mapping-spec/                 # declarative mapping DSL + validator
  adapter-codegen/              # Java generator, templates, test generation
  adapter-runtime/              # execution, telemetry, error policy abstractions
  adapters/
    legacy-crm-to-customer/
    customer-to-pega/
    customer-to-mulesoft/
  registry-admin/               # discovery, promotion, drift detection
  catalog-indexer/               # structural and operational lineage
  integration-tests/
```

The generated contract JAR should have no dependency on a live production registry at build time. Publish it with schema sources, versions and dependency lock information. Application build pipelines resolve immutable artifact coordinates. Keep the generator independently versioned, deterministic and free of environment-specific schema IDs.

In Gradle-centric applications (including Spring Boot projects), use the format-specific code generator and a verified registry plugin or call the REST API in deployment tooling. Confluent's documented first-party Schema Registry plugin is for Maven; do not introduce an unreviewed Gradle plugin into a regulated build.

## 8.3 Worked adapter: legacy CRM to governed event

Suppose the source CRM emits this shape. Its customer ID is local, not authoritative enterprise identity.

`LegacyRegistration.java`:

```java
package govdiscovery.example;

public record LegacyRegistration(
    String transactionId,       // immutable source event identity
    String localCustomerCode,
    long acceptedAtEpochMillis,
    String stateCode
) {}
```

The target is CustomerRegistered from section 2. The following mapping contract is organization-defined, not a native Schema Registry DSL.

```yaml
apiVersion: govdiscovery/v1
kind: InterfaceMapping
id: urn:govdiscovery:mapping:legacy-crm-to-customer
version: 1.0.0
source:
  object: legacy-crm.registration
  version: 1
target:
  contract: urn:govdiscovery:contract:customer:customer-registered:v1
  release: 1.1.0
  subject: customer.registration.events.v1-value
fields:
  - target: eventId
    source: transactionId
    operation: requireNonBlank
    rationale: source supplies globally namespaced stable event identity
  - target: customerId
    source: localCustomerCode
    operation: identityCrosswalk
    reference: crm-to-enterprise-customer
    onMissing: quarantine-or-retry-by-cause
  - target: registeredAt
    source: acceptedAtEpochMillis
    operation: epochMillisToInstant
  - target: status
    source: stateCode
    operation: approvedEnumMap
    values:
      P: PENDING
      A: APPROVED
      R: REJECTED
      U: UNKNOWN
    onUnknown: reject
  - target: sourceSystem
    operation: constant
    value: legacy-crm
delivery:
  messageKey: customerId
  idempotencyKey: eventId
  onValidationFailure: quarantine
  onTransientDependencyFailure: retry-with-backoff
```

An enterprise crosswalk resolves the CRM-local code to the canonical ID. For a real source, ensure transaction IDs are globally scoped (e.g., add a stable source namespace if needed) and establish what happens when a record has no crosswalk. Never invent a customer identity when missing.

### Step 1: generate a format-independent intermediate Java binding

`CanonicalRegistration.java`:

```java
package govdiscovery.example;

import govdiscovery.customer.events.RegistrationStatus;
import java.time.Instant;

public record CanonicalRegistration(
    String eventId,
    String customerId,
    Instant registeredAt,
    RegistrationStatus status,
    String sourceSystem
) {}
```

Here the intermediate uses the contract's generated enum for convenience. If you need strong domain isolation, use a separate domain enum and an explicit boundary mapping. The intermediate shape exposes a stable set of target properties to the mapper compiler, avoiding accidental interaction with generated Avro builder utility methods.

### Step 2: generate a typed MapStruct interface

`RegistrationMapper.java`:

```java
package govdiscovery.example;

import govdiscovery.customer.events.RegistrationStatus;
import java.time.Instant;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.Named;
import org.mapstruct.ReportingPolicy;
import org.mapstruct.factory.Mappers;

@Mapper(unmappedTargetPolicy = ReportingPolicy.ERROR)
public interface RegistrationMapper {
    RegistrationMapper INSTANCE = Mappers.getMapper(RegistrationMapper.class);

    @Mapping(target = "eventId", source = "source.transactionId",
             qualifiedByName = "requiredText")
    @Mapping(target = "customerId", source = "enterpriseCustomerId",
             qualifiedByName = "requiredText")
    @Mapping(target = "registeredAt", source = "source.acceptedAtEpochMillis",
             qualifiedByName = "epochMillis")
    @Mapping(target = "status", source = "source.stateCode",
             qualifiedByName = "statusCode")
    @Mapping(target = "sourceSystem", constant = "legacy-crm")
    CanonicalRegistration map(LegacyRegistration source,
                              String enterpriseCustomerId);

    @Named("requiredText")
    default String requiredText(String value) {
        if (value == null || value.isBlank())
            throw new IllegalArgumentException("Required identifier is blank");
        return value;
    }

    @Named("epochMillis")
    default Instant epochMillis(long value) {
        return Instant.ofEpochMilli(value);
    }

    @Named("statusCode")
    default RegistrationStatus statusCode(String code) {
        if (code == null) throw new IllegalArgumentException("Null state code");
        return switch (code) {
            case "P" -> RegistrationStatus.PENDING;
            case "A" -> RegistrationStatus.APPROVED;
            case "R" -> RegistrationStatus.REJECTED;
            case "U" -> RegistrationStatus.UNKNOWN;
            default -> throw new IllegalArgumentException("Unapproved state code");
        };
    }
}
```

MapStruct generates an implementation during compilation. You review the approved specification and typed mapping interface, not hundreds of hand-written setters. ReportingPolicy.ERROR catches unmapped target properties in the intermediate model (although implicit name-based mappings are possible; the manifest validator must separately require an explicit decision for every governed target field). An adapter should use one mapper instance rather than dynamically compiling code for each message.

### Step 3: execute approved lookups and bind to Avro

`LegacyAdapter.java`:

```java
package govdiscovery.example;

import govdiscovery.customer.events.CustomerRegistered;
import java.util.Objects;
import java.util.Optional;

public final class LegacyAdapter {
    @FunctionalInterface
    public interface IdentityCrosswalk {
        Optional<String> enterpriseId(String localCustomerCode);
    }

    public static final class UnmappedIdentityException
        extends RuntimeException {
        public UnmappedIdentityException() {
            super("Required identity mapping not found");
        }
    }

    private final IdentityCrosswalk crosswalk;
    private final RegistrationMapper mapper;

    public LegacyAdapter(IdentityCrosswalk crosswalk) {
        this.crosswalk = Objects.requireNonNull(crosswalk);
        this.mapper = RegistrationMapper.INSTANCE;
    }

    public CustomerRegistered adapt(LegacyRegistration source) {
        Objects.requireNonNull(source);
        if (source.localCustomerCode() == null ||
            source.localCustomerCode().isBlank()) {
            throw new IllegalArgumentException("Blank local customer code");
        }
        // Distinguish a confirmed missing match from transport failure.
        // The crosswalk implementation throws a typed transient exception
        // when its backing dependency is unavailable.
        String enterpriseId = crosswalk.enterpriseId(source.localCustomerCode())
            .orElseThrow(UnmappedIdentityException::new);
        CanonicalRegistration c = mapper.map(source, enterpriseId);
        if (c.eventId() == null || c.eventId().isBlank() ||
            c.customerId() == null || c.customerId().isBlank()) {
            throw new IllegalArgumentException("Missing event identity");
        }
        return CustomerRegistered.newBuilder()
            .setEventId(c.eventId())
            .setCustomerId(c.customerId())
            .setRegisteredAt(c.registeredAt())
            .setStatus(Objects.requireNonNull(c.status()))
            .setSourceSystem(c.sourceSystem())
            .build();
    }
}
```

The crosswalk interface makes the important semantic dependency explicit. The mapper remains pure: no database calls, Kafka publication, clock reads, random numbers or hidden lookups. The adapter coordinates controlled side effects and validation. Test transient lookup failures separately from confirmed unknown mappings.

### Step 4: generate a Java interface from a governed intermediate representation

A platform generator should parse both contract formats into a type model, validate the reviewed mapping plan, then generate code using trusted templates (JavaPoet or a structured text generator). Do not generate arbitrary Java expressions from an untrusted YAML field.

Suggested intermediate representation:

```java
public record FieldDescriptor(
    String path, String physicalType, String logicalType,
    boolean nullable, boolean hasDefault, String semanticId,
    String classification
) {}

public enum Operation {
    COPY, REQUIRE_NON_BLANK, EPOCH_MILLIS_TO_INSTANT,
    IDENTITY_CROSSWALK, APPROVED_ENUM_MAP, CONSTANT
}

public record MappingField(
    String targetPath, String sourcePath, Operation operation,
    String transformationRef
) {}
```

Generate a validated plan, not arbitrary Java source supplied by a user:

```java
import java.util.*;

public final class MappingPlanValidator {
    public static void verifyCoverage(Set<String> requiredTargetPaths,
                                      List<MappingField> mappings) {
        Set<String> targets = new HashSet<>();
        for (MappingField field : mappings) {
            if (!requiredTargetPaths.contains(field.targetPath())) {
                throw new IllegalArgumentException(
                    "Unexpected target: " + field.targetPath());
            }
            if (!targets.add(field.targetPath())) {
                throw new IllegalArgumentException(
                    "Duplicate mapping for: " + field.targetPath());
            }
            if (field.operation() != Operation.CONSTANT &&
                (field.sourcePath() == null || field.sourcePath().isBlank())) {
                throw new IllegalArgumentException("Mapping has no source");
            }
        }
        Set<String> missing = new TreeSet<>(requiredTargetPaths);
        missing.removeAll(targets);
        if (!missing.isEmpty())
            throw new IllegalArgumentException("Unmapped fields: " + missing);
    }
}
```

This is a coverage-check sketch, not a complete generator. A production generator must also:

1. Parse schemas with format-aware libraries and resolve all pinned references; detect unknown paths.
2. Validate type conversions, nullability, cardinality, timestamp units, enum coverage, numeric overflow and precision.
3. Apply classification policy and prohibit unapproved sensitive-to-less-sensitive transformations.
4. Allow only registered transformation IDs and reviewed constants.
5. Validate Java identifiers, restrict output paths and escape generated annotation/string literals (using structured APIs rather than string concatenation).
6. Emit mapper interfaces, schema-binding code, test fixtures and field-level lineage edges.
7. Generate deterministic output with a fixed ordering, generator version, source digest and mapping digest. No timestamp in generated source unless intentionally reproducible.
8. Compile, run tests, and ensure generated bindings cover the actual target schema, not merely the intermediate record.

Pseudocode for the generator's build phase:

```text
load contract.lock + mapping.yaml
resolve references and verify content digests
sourceModel = parse(source schema)
targetModel = parse(target schema)
plan = lintAndCompile(mapping, sourceModel, targetModel, policy)
emitCanonicalBinding(plan)
emitMapStructInterface(plan, approvedTransformations)
emitAvroBuilderAdapter(plan)
emitFixtureTestScaffold(plan)
emitMappingLineage(plan)
compileAndTest()
publishImmutableJar()
```

The actual Java compiler and annotation processor provide the mechanical generation. Generating decisions about business semantics, identity translation and lossiness requires domain approval. AI can propose a mapping plan and test candidates, but should not approve its own semantic assumptions or introduce dynamic executable transformations.

### Multi-version adapter pattern

For long-lived integrations, create direct mappings to the canonical model when old versions remain active. Prefer composing only approved, lossless migrations; avoid an unbounded chain v1 → v2 → v3 → v4 with ambiguous transformations.

```mermaid
flowchart LR
    A["Source contract 1.0"] --> M1["Adapter v1"]
    B["Source contract 1.2"] --> M2["Adapter v2"]
    M1 --> C["Canonical customer event"]
    M2 --> C
    C --> P1["Pega case adapter 2.0"]
    C --> S1["MuleSoft API adapter 1.4"]
    C --> K1["Kafka Streams projection"]
```

At runtime, select an approved adapter by logical source contract/release or a verified local schema identity mapping. A numeric ID alone is insufficient across registries. For simple compatible additions, Avro reader schema resolution may eliminate the need for a bespoke version adapter.

## 8.4 Integrating Oracle, DB2, Debezium, MuleSoft and Pega

| Source/target | Recommended integration treatment |
|---|---|
| Oracle/DB2 CDC | Land a governed raw change stream, preserving CDC metadata and approved keys. Derive business events in an adapter, avoiding direct enterprise coupling to source table layouts. |
| Debezium PostgreSQL | Govern connector envelope, source metadata, operation, before/after semantics, deletes and tombstones. Document snapshot vs live event meaning. |
| Kafka Connect | Use supported converters (AvroConverter, ProtobufConverter or JsonSchemaConverter), separate key/value config, and approved subject/registration strategy. Converter-generated contracts need review rather than runtime implicit approval. |
| MuleSoft | Publish an adapter artifact or governed mapping spec for consumer-specific API representation; retain connection to source event/field lineage. |
| Pega | Define versioned case request DTOs and intentional mappings; preserve identity and correlation across asynchronous case creation. |
| Spring Boot | Generate shared contract JAR; inject typed adapter and publisher components; test transactions and idempotency. |
| Kafka Streams / Flink | Account for schema history on input, output, intermediate topics and state restoration; validate engine support for any data-contract rules. |

Kafka Connect converters act between Connect's internal data model and Kafka's representation, not as general-purpose semantic adapters. A raw connector payload can be faithfully registered but still be the wrong public domain event.

```properties
# Illustrative standalone/worker or connector override; pre-register actual
# converter-generated schemas and test reference behavior before disabling registration.
value.converter=io.confluent.connect.avro.AvroConverter
value.converter.schema.registry.url=https://registry.example.internal
value.converter.auto.register.schemas=false
key.converter=org.apache.kafka.connect.storage.StringConverter
```

Using StringConverter is appropriate only when the Connect record key can intentionally be represented as a string; structured keys should usually receive a governed schema-backed converter. Confirm the expected Connect-generated schema and any connector-specific metadata.

## 8.5 Adapter governance and operations

- Treat mapping artifacts as interfaces in their own right, with owners, compatibility expectations, approvals and source/target version pins.
- Capture every derived field's source paths and operation in the catalog; distinguish transformations from references and identity relationships.
- Avoid publishing enriched data to consumers with weaker access requirements than the original.
- Record mapping version, outcome and source event ID in operational metadata where approved; never log full regulated payloads by default.
- Enforce output validation before publish. Observe error classes, retry counts, DLT depth, latency, missing identities and reconciliation drift.
- Exactly-once within Kafka transactions does not make SQL writes or Pega/API side effects atomic; use application-level deduplication and outbox/inbox techniques as appropriate.

# 9. Testing strategies

## 9.1 Contract test pyramid

| Test | Typical location | Purpose |
|---|---|---|
| Schema parse/lint | Pull request | Valid syntax, references, names, metadata |
| Compatibility history | Pull request and promotion | Candidate vs required historical versions |
| Semantic policy | Pull request | Units, ID scope, classification, consumption purpose |
| Mapper unit tests | Adapter module | Field transformations, nulls, enum and identity errors |
| Format round-trip | Contract module | Actual writer/reader behavior |
| Registry integration | Ephemeral matching registry | Exact subject lookup, references, IDs, auth, rules |
| Broker integration | Kafka + Registry | Produce, consume, partitions, failure policy |
| Historical replay | Stage | Old data and state restoration against new binaries |
| CDC integration | Connector test environment | Snapshot, deletes, tombstones and schema changes |
| DR exercise | Isolated recovery exercise | Replicated data decode, fencing and failover |

Generate positive and negative fixtures from a mapping plan, but add domain-authored examples especially for ambiguous data, boundaries and irreversible operations.

## 9.2 Mapping tests

`RegistrationMapperTest.java`:

```java
package govdiscovery.example;

import govdiscovery.customer.events.CustomerRegistered;
import govdiscovery.customer.events.RegistrationStatus;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import static org.junit.jupiter.api.Assertions.*;

class RegistrationMapperTest {
    @Test void translatesLegacyRegistration() {
        var source = new LegacyRegistration(
            "crm:tx-001", "local-42", 1768912200000L, "A");
        var adapter = new LegacyAdapter(key -> Optional.of("enterprise-42"));

        var event = adapter.adapt(source);

        assertEquals("crm:tx-001", event.getEventId());
        assertEquals("enterprise-42", event.getCustomerId());
        assertEquals(Instant.ofEpochMilli(1768912200000L), event.getRegisteredAt());
        assertEquals(RegistrationStatus.APPROVED, event.getStatus());
        assertEquals("legacy-crm", event.getSourceSystem());
    }

    @Test void rejectsAnUnapprovedStatus() {
        var source = new LegacyRegistration("evt-1", "local-1", 0L, "X");
        var adapter = new LegacyAdapter(key -> Optional.of("enterprise-1"));
        assertThrows(IllegalArgumentException.class, () -> adapter.adapt(source));
    }

    @Test void rejectsMissingCrosswalk() {
        var source = new LegacyRegistration("evt-1", "local-1", 0L, "P");
        var adapter = new LegacyAdapter(key -> Optional.empty());
        assertThrows(LegacyAdapter.UnmappedIdentityException.class,
            () -> adapter.adapt(source));
    }

    @Test void verifiesTargetSchemaCoverage() {
        // Replace the literal with generated approved mapping targets in CI.
        var expected = Set.of("eventId", "customerId", "registeredAt",
                              "status", "sourceSystem");
        var actual = CustomerRegistered.getClassSchema().getFields()
            .stream().map(f -> f.name()).collect(Collectors.toSet());
        assertEquals(expected, actual);
    }
}
```

This last test forces a mapping update/review when the physical contract gets a new field, even if the new field is structurally optional. A field can be intentionally defaulted or ignored, but it needs an explicit policy entry.

## 9.3 Avro compatibility test independent of a registry

A writer/reader resolution integration test is stronger than asserting only that a schema syntax parses:

```java
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import java.io.ByteArrayOutputStream;
import static org.junit.jupiter.api.Assertions.*;

static void verifyReaderDefaults(Schema v1, Schema v2) throws Exception {
    var old = new GenericData.Record(v1);
    old.put("eventId", "evt-old");
    old.put("customerId", "cust-1");
    old.put("registeredAt", 0L);
    old.put("status", new GenericData.EnumSymbol(
        v1.getField("status").schema(), "PENDING"));
    var bytes = new ByteArrayOutputStream();
    var encoder = EncoderFactory.get().binaryEncoder(bytes, null);
    new GenericDatumWriter<GenericRecord>(v1).write(old, encoder);
    encoder.flush();

    var reader = new GenericDatumReader<GenericRecord>(v1, v2);
    var decoded = reader.read(null,
        DecoderFactory.get().binaryDecoder(bytes.toByteArray(), null));
    assertEquals("cust-1", decoded.get("customerId").toString());
    assertNull(decoded.get("sourceSystem"));
}
```

Load v1 and v2 from separate schema files using separate Avro parsers because their fully qualified type names are identical. The test above uses Avro directly, so it does not exercise Confluent framing or registration. Use a real registry integration test for those functions.

Use Confluent's `MockSchemaRegistryClient` or the supported mock registry URL pattern for fast serializer tests when appropriate. A mock is not a substitute for verifying ACLs, real compatibility enforcement, network failures, references, exporters and licensed rules against a matching deployment. For integration tests, run approved Kafka/Schema Registry images with Testcontainers or an ephemeral namespace.

### Required negative scenarios

- Unknown schema ID in destination registry.
- Stale contract metadata vs actual registry content.
- Wrong subject naming strategy or context.
- Backward-compatible change that breaks semantic units.
- Unknown enum and nulls in required fields.
- Consumer sees both v1 and v2 on a single partition.
- Tombstone on a compacted topic.
- Cold application starts while registry is temporarily unavailable.
- Missing mapping vs transient crosswalk failure.
- Rebalance/duplicate delivery; verify no duplicate external side effects.
- Sensitive field blocked by a proposed target contract policy.
- Schema reference already in use by parents during deprecation.
- Multi-site replay after schema linking lag or failover.

# 10. Schema-as-code and CI/CD

## 10.1 Git is the desired state; registry is runtime truth

Use Git to version intent, manifests, schemas, mappings, policy and approval history. Registry exports reveal actual registrations. Compare the two but do not mistake one for the other. Earlier historical registrations may exist outside current Git HEAD; retain a locked historical archive.

Recommended workflow:

```mermaid
flowchart LR
    PR["Pull request"] --> L["Lint schema and governance manifest"]
    L --> H["Check compatibility against history"]
    H --> G["Generate bindings / adapters"]
    G --> T["Test business and wire contracts"]
    T --> R["Impact and owner approval"]
    R --> B["Build signed immutable release"]
    B --> DEV["Register in dev"]
    DEV --> ST["Promote to stage"]
    ST --> PROD["Approved production promotion"]
    PROD --> AUD["Record IDs, versions, digests and test evidence"]
```

On pull requests, test against a trusted baseline from the intended target and required history, using read-only registry access or an exported snapshot. Do not change production compatibility from CI PR jobs. Separate code validation from privileged promotion. Handle concurrency through a release lock per environment/context/subject; registry checks still arbitrate registration.

## 10.2 Maven plugin and REST automation

The plugin configured in the sample POM can run:

```bash
export SCHEMA_REGISTRY_URL=https://registry.stage.example.internal

# With required authentication/TLS configuration supplied by CI:
mvn schema-registry:validate
mvn schema-registry:test-compatibility
# Only in an approved promotion job, using a limited service principal:
mvn schema-registry:register
```

Also investigate `schema-registry:download`, `test-local-compatibility` and `set-compatibility` for their specific workflows. Pin versions on download; never use unreviewed latest as your reproducible build input. Review documented XML subject escaping, schema types, reference declarations and plugin authentication parameters. If registry metadata, contexts or references require more sophisticated promotion logic, use the REST API directly.

REST-based promotion algorithm:

```text
verify signed release, manifest digests and required approvals
resolve target registry identity + context from trusted environment config
acquire per-subject promotion lock
verify configured compatibility matches approved policy
topologically sort contract reference dependencies
for each dependency and then parent:
    resolve exact approved schema/references for the local registry
    check compatibility for existing subject
    register missing candidate, never override incompatible result
    read exact subject/version response
    verify schema type, canonicalized definition, metadata, rules and references
    store receipt in append-only deployment ledger
validate runtime lookup from expected producer principal
release lock
publish catalog observation and trigger approved deployment
```

In the presence of a network failure after registration, check exact schema lookup before retrying. Idempotency requires the same approved schema and references, not submitting something reconstructed from latest. Keep HTTP response bodies for errors after redaction, retry only transient conditions, and use strict TLS.

## 10.3 Illustrative GitHub Actions pipeline (skeleton)

This skeleton demonstrates separation of stages. It uses organization-defined commands that the platform team must implement; it is not directly runnable without them. Pin approved action commit SHAs and use an organization-controlled secret/runner policy in production.

```yaml
name: schema-contract
on:
  pull_request:
  push:
    branches: [main]
permissions:
  contents: read

jobs:
  validate:
    runs-on: [self-hosted, contract-ci]
    steps:
      - uses: actions/checkout@v4
      - name: Validate semantics and governance
        run: ./ci/validate-contracts.sh
      - name: Check against approved history
        run: ./ci/check-compatibility-readonly.sh
      - name: Compile and test
        run: mvn -B verify
  release:
    if: github.event_name == 'push'
    needs: validate
    runs-on: [self-hosted, contract-ci]
    steps:
      - uses: actions/checkout@v4
      - name: Build immutable signed release
        run: ./ci/build-and-publish-release.sh
  promote-stage:
    if: github.event_name == 'push'
    needs: release
    environment: staging
    runs-on: [self-hosted, stage-promotion]
    steps:
      - uses: actions/checkout@v4
      - run: ./ci/promote-release.sh staging "$GITHUB_SHA"
  promote-prod:
    if: github.event_name == 'push'
    needs: promote-stage
    environment: production # configure required reviewers in repository settings
    concurrency: schema-production
    runs-on: [self-hosted, prod-promotion]
    steps:
      - uses: actions/checkout@v4
      - run: ./ci/promote-release.sh production "$GITHUB_SHA"
```

Production promotion downloads and verifies the already built artifact rather than regenerating source and dependencies. Configure branch protection, least-privilege artifact publication, required reviewers, isolated runners and auditable workload identities. Untrusted pull requests must not run with credentials or network access to production. Self-hosted runners need separate trust zones; workflow labels alone are not isolation.

## 10.4 Release ledger and drift

Example promotion receipt (illustrative, IDs are made-up):

```json
{
  "contractId": "urn:govdiscovery:contract:customer:customer-registered:v1",
  "release": "1.1.0",
  "commit": "<approved commit SHA>",
  "artifact": "govdiscovery:customer-events:1.1.0",
  "schemaDigest": "<sha256 of agreed canonical release representation>",
  "registry": "prod-east",
  "context": ".",
  "subject": "customer.registration.events.v1-value",
  "version": 2,
  "schemaId": 1081,
  "compatibility": "BACKWARD_TRANSITIVE",
  "references": [],
  "approvalRef": "ADR-0142",
  "status": "verified"
}
```

Periodically compare actual schemas, effective compatibility, reference versions and relevant metadata/rules with approved releases. Unexpected changes should generate findings, not automatic destructive repair. Record observed history, including soft deletions and unknown subjects. Preserve IDs and historic mappings needed for data retention and decoding.

# 11. Multi-environment and multi-datacenter architecture

## 11.1 Separate promotion from disaster-recovery replication

There are two different synchronization problems:

1. **SDLC promotion:** Move an approved logical contract from development to test to production. IDs and versions may differ; environments contain different data and independent registry histories.
2. **Data replication / disaster recovery:** If Kafka records are copied byte-for-byte between sites, the destination deserializers must resolve the writer schema IDs encoded in those records to the correct schema definitions and references. This is a stronger requirement than having equivalent schemas registered somewhere.

Confusing these two is a common architecture error.

```mermaid
flowchart TB
    A["Git + signed contract artifacts"] -->|"promote logical contract"| D["DEV registry / Kafka"]
    A -->|"promote logical contract"| T["TEST / STAGE registry / Kafka"]
    A -->|"approved register"| E["PROD East registry"]
    E -->|"Schema Linking: coordinated ID mapping"| W["PROD West registry"]
    K1["PROD East Kafka topics"] -->|"replicate data"| K2["PROD West Kafka topics"]
    E --- K1
    W --- K2
    C1["East applications"] --> E
    C1 --> K1
    C2["West standby apps"] --> W
    C2 --> K2
```

The diagram is an active/passive example; active/active requires a more careful context and ownership model.

## 11.2 Environment isolation and promotion matrix

| Aspect | Development | Stage | Production |
|---|---|---|---|
| Registry deployment | Isolated; temporary developer namespaces permitted | Production-like independent cluster/context | Controlled production registry per regional topology |
| Data | Synthetic only by default | Sanitized/synthetic or formally approved | Governed business events |
| Runtime schema writes | Sandbox only, where justified | Promotion principal | Promotion principal only |
| Compatibility | Production standard on shared subjects | Same as prod | Approved per contract |
| Secrets | Dev identity | Dedicated stage identity | Dedicated prod identity |
| Contract artifacts | Candidate versions | Approved release candidate | Same immutable artifact tested in stage |
| Schema IDs | Environment-assigned | Environment-assigned | Local or explicitly synchronized within DR scope |
| Rollback | Rebuild sandbox if needed | Exercise mixed versions | Roll application back safely, retain schema history |

Maintain registry discovery configuration separately from contract source. Example:

```yaml
registries:
  dev:
    id: sr-dev
    endpoint: https://schema-registry.dev.example.internal
    context: "."
  stage:
    id: sr-stage
    endpoint: https://schema-registry.stage.example.internal
    context: "."
  prod-east:
    id: sr-prod-east
    endpoint: https://schema-registry.east.example.internal
    context: "."
  prod-west:
    id: sr-prod-west
    endpoint: https://schema-registry.west.example.internal
    context: "."
```

This is application/platform configuration, not a Confluent config schema. Use the same subject naming contract in isolated environments when practical. Avoid adding environment suffixes to every subject if registry isolation already supplies the boundary.

## 11.3 ID consistency across two independent production clusters

Suppose site A encodes CustomerRegistered with ID 42, and site B's independently populated default context already uses ID 42 for another schema. Simply copying bytes from A to B creates an ambiguous or incorrect decode. The worst case is not a clean exception: it is parsing under the wrong schema.

Options:

| Design | Pros | Limitations |
|---|---|---|
| One authoritative registry serving both locations | One metadata authority | Inter-site availability/latency dependency; requires real HA for metadata store |
| Schema Linking and appropriately scoped destination | Maintains imported mappings for replicated records | Licensed feature, requires planning modes/contexts, exporter health and failover |
| Separate site contexts preserving source identities | Allows separate ID namespaces | Readers/routing must know correct source context; context not encoded in 7.9 payload prefix |
| Decode/transform/re-encode in destination | Destination can assign independent IDs | Changes bytes; compute, latency, failure, ordering and semantic impacts |
| Blind independent registrations with same names | Simple | Unsafe for raw byte replication; do not use |

Schema Linking uses exporters and contexts. Confluent Platform supports this feature in eligible editions from 7.0 onward. An exporter propagates schemas to a destination; importing into the appropriate destination scope preserves needed IDs and versions where supported by the linking configuration. Plan context naming, subject renaming and writer authority before migration. Schema Linking is not Kafka data replication; pair it with your approved replication mechanism and verify both independently.

For your two independent on-premises KRaft clusters: prefer a single authoritative registration site per replicated stream/catalog partition, with the other site able to decode those exact IDs. Use fencing and controlled failover if switching the authoritative writer. Do not configure two independent sites to allocate schema IDs freely in the same destination ID namespace and then assume their mixed records are interchangeable.

### Active/active design caveat

If site A and site B can originate distinct streams, define explicit origin ownership and preserve ID interpretation (e.g., independent source contexts and known origin-specific topics/decoder endpoints, or a governed shared registry authority). Context is not carried in the ordinary 7.9 ID prefix. Sending raw records from two ID namespaces into a single undifferentiated destination topic and hoping the consumer can infer the correct context is unsafe. If merging requires re-encoding, design and test the bridge as a first-class transformation.

## 11.4 Failover and recovery runbook

Establish a workload-specific RPO/RTO and test schema resolution as a distinct dependency.

1. Monitor exporter status and last progress alongside Kafka data replication. Alert when replicated topic records reference schema IDs not resolvable in the receiving context.
2. Before a planned cutover, freeze registration and affected writer changes; confirm registry synchronization and sufficient data replication.
3. Fence the original writer/registration principal as dictated by the architecture. Establish the new authority unambiguously.
4. If using Schema Linking, follow the documented relationship and mode transition for the exact topology (e.g., imported subjects/contexts versus global mode); do not indiscriminately force registry-wide IMPORT/READWRITE changes.
5. Validate in destination: lookup representative historical and recent IDs, resolve referenced types, deserialize test records, authenticate production-like clients, verify subject policies.
6. Redirect registry and Kafka endpoints as a coordinated change. Ensure client caches cannot carry ID interpretations from an unrelated registry/context. Restart/recreate affected clients when switching authority and test cache behavior.
7. Validate consumer offsets, state restoration, duplicate handling, lag, app-level processing and outbound adapter reconciliations.
8. Before failback, synchronize registrations made during the outage, prevent conflicting writers, reverse/restore replication in approved order and repeat read tests.

Never rebuild a new registry from a Git repository and expect the new sequence of assigned IDs to decode historical Kafka messages. Preserve/restore the metadata store or use supported import/linking workflows that preserve the required ID interpretability, along with policies and references. Back up authorization, configuration, certificates/keys and deployment manifests via approved mechanisms separately from schema definitions. Audit and rehearse restoration.

Read the [Confluent 7.9 Schema Linking guide](https://docs.confluent.io/platform/7.9/schema-registry/schema-linking-cp.html) for precise exporter, mode, context, synchronization and failover steps.

# 12. Security and regulated workloads

## 12.1 Separate trust relationships

```mermaid
flowchart LR
    A["Producer / consumer identity"] -->|"TLS + auth; topic/group authorization"| K["Kafka brokers"]
    A -->|"HTTPS + registry subject authorization"| S["Schema Registry"]
    S -->|"Separate Kafka service identity"| M["Broker: _schemas"]
    P["CI promotion identity"] -->|"approved subject write"| S
    I["Discovery service identity"] -->|"read permitted inventory"| S
```

Kafka authorization and Schema Registry authorization are separate. An application with access to a topic is not necessarily allowed to register its schemas, and a user able to read a schema definition is not thereby authorized to read sensitive values in Kafka.

### Least privilege matrix (conceptual; translate into your RBAC/ACL scheme)

| Principal | Kafka | Registry |
|---|---|---|
| Producer runtime | Write approved topics | Read required schema/subjects |
| Consumer runtime | Read topics, group permissions | Read historical writer and relevant subjects |
| Promotion service | Generally no payload access | Read/register approved subject namespaces |
| Governance policy admin | No business payload access by default | Manage scoped policy under separate approval |
| Discovery service | Metadata describe/list and separately approved group/topology access | Read only allowed subject inventory and versions |
| Registry service | Required internal metadata topic and cluster permissions | Service administration as configured |
| Break-glass administrator | Scoped, time-bound authorized privilege | Scoped, time-bound mode/delete/config controls |

Confluent's fine-grained Schema Registry security plugin is a commercial component. It supports separate registry-level subject permissions, using RBAC and/or ACLs as supported and configured. If both authorization mechanisms are active, verify combined authorization behavior rather than assuming they restrict one another. Confirm that permissions include required reference/ID-resolution operations and are narrowed to the intended subjects.

## 12.2 Self-managed TLS example

A shortened **configuration fragment**, not a complete OpenShift deployment:

```properties
# Registry server -> HTTPS clients
listeners=https://0.0.0.0:8081
host.name=sr-0.sr-headless.prod.svc.cluster.local
ssl.keystore.type=PKCS12
ssl.keystore.location=/etc/sr/tls/server.p12
ssl.truststore.type=PKCS12
ssl.truststore.location=/etc/sr/tls/trust.p12
ssl.client.authentication=REQUIRED
inter.instance.protocol=https

# Registry service -> Kafka brokers
kafkastore.bootstrap.servers=SSL://kafka.prod.example.internal:9093
kafkastore.security.protocol=SSL
kafkastore.ssl.truststore.type=PKCS12
kafkastore.ssl.truststore.location=/etc/sr/tls/kafka-trust.p12
kafkastore.ssl.keystore.type=PKCS12
kafkastore.ssl.keystore.location=/etc/sr/tls/kafka-client.p12
kafkastore.topic=_schemas
kafkastore.topic.replication.factor=3
schema.compatibility.level=backward_transitive

# Required password/identity/security-plugin settings intentionally omitted.
# Inject via your secret/config management integration; do not commit secrets.
```

Each pod needs a suitable advertised hostname and corresponding certificate identity. Production configuration must include inter-instance TLS trust/authentication, authentication mapping, correct permissions, store/key passwords and approved authorization plugin configuration. Validate the exact properties against the platform version and topology. Do not disable hostname verification to fix certificate SAN issues.

Example Java properties for the two distinct TLS client connections (fragment):

```java
p.put("security.protocol", "SSL");
p.put("ssl.truststore.type", "PKCS12");
p.put("ssl.truststore.location", "/etc/app/tls/kafka-trust.p12");
p.put("ssl.truststore.password", KafkaConfig.env("KAFKA_TRUST_PASSWORD"));
p.put("ssl.keystore.type", "PKCS12");
p.put("ssl.keystore.location", "/etc/app/tls/kafka-client.p12");
p.put("ssl.keystore.password", KafkaConfig.env("KAFKA_KEYSTORE_PASSWORD"));
p.put("ssl.key.password", KafkaConfig.env("KAFKA_KEY_PASSWORD"));

p.put("schema.registry.ssl.truststore.type", "PKCS12");
p.put("schema.registry.ssl.truststore.location", "/etc/app/tls/sr-trust.p12");
p.put("schema.registry.ssl.truststore.password", KafkaConfig.env("SR_TRUST_PASSWORD"));
p.put("schema.registry.ssl.keystore.type", "PKCS12");
p.put("schema.registry.ssl.keystore.location", "/etc/app/tls/sr-client.p12");
p.put("schema.registry.ssl.keystore.password", KafkaConfig.env("SR_KEYSTORE_PASSWORD"));
p.put("schema.registry.ssl.key.password", KafkaConfig.env("SR_KEY_PASSWORD"));
```

In your mTLS/OIDC environment, confirm what authentication mechanism authorizes each surface: broker SASL/OAuth or TLS identity, registry client certificate, HTTP authentication/token and Confluent MDS/RBAC configuration. TLS trust and OIDC authentication solve different problems; do not assume a broker token automatically authorizes an HTTP registry operation. Configure documented `basic.auth.*` or bearer authentication settings when required by the installed registry security configuration. Enforce credential rotation and test overlap windows.

## 12.3 Broker-side schema ID validation

Where supported by Confluent Server, topic-level schema ID validation can help reject records with unapproved schema IDs:

```properties
confluent.value.schema.validation=true
```

For a schema-backed key, separately consider `confluent.key.schema.validation=true`; do not turn it on for an ordinary string-serialized key. Configure and test broker authentication to the correct registry/context and subject naming policy. This validates ID association/framing according to the broker feature; it does not inspect the full payload for correctness, execute arbitrary data rules or replace topic authorization. Tombstones and null handling require explicit testing.

## 12.4 Sensitive data and audit

- Classify fields and derived outputs; use data minimization and purpose-based access. Schema metadata can reveal sensitive system structure even without payload values.
- Keep schema definitions, registry exports, mapper configs and catalog search indexes under appropriate access controls.
- Do not embed real PII, credentials, account numbers or production examples in schema defaults, docs, logs, test fixtures or mapping manifests.
- Keep consumer and DLT access restrictive. Design deletion/retention according to approved organizational policies and obligations; deleting a schema is not deleting Kafka payloads.
- Use approved encryption/key-management patterns for sensitive data. Tags and structural compatibility are not proof of encryption or regulatory compliance.
- Record who proposed, approved, promoted, changed policy, changed mode or retired each contract. Preserve immutable evidence where policy requires.
- Design mapping lineage authorization so a user without access to an object cannot discover restricted names, fields, relationships or endpoints through graph paths or exports.

See [Schema Registry security plugin](https://docs.confluent.io/platform/7.9/confluent-security-plugins/schema-registry/install.html), [Schema Registry ACL authorizer](https://docs.confluent.io/platform/7.9/confluent-security-plugins/schema-registry/authorization/sracl_authorizer.html), and [broker-side ID validation](https://docs.confluent.io/platform/7.9/schema-registry/schema-validation.html).

# 13. Operational reliability and troubleshooting

## 13.1 Operate the metadata store as critical infrastructure

The `_schemas` topic is a durable single-partition changelog and must retain the required compacted history. Review its actual replication factor, ISR and cleanup policy. Setting the registry's desired replication factor alone does not prove it was achieved. Use appropriate broker durability settings and monitor backing Kafka health.

In OpenShift/Kubernetes:

- Multiple registry replicas in separate failure domains with a PodDisruptionBudget, topology spread and tested rolling updates.
- Readiness should demonstrate useful registry availability and initialization within operational constraints; avoid expensive or mutating health checks.
- Resource requests/limits based on actual registry schema counts, reference complexity and cache/runtime behavior.
- Network policy for clients, inter-instance communication, metadata broker and required authentication endpoints.
- Secret/certificate rotation, expiration alerting, trust-bundle lifecycle and test of cold restart.
- A consistent registry identity/group configuration. Ensure distinct environments/authority scopes do not unintentionally share the metadata topic.
- Backups and tested restore procedures designed with Kafka and schema ID consistency as a unit.

## 13.2 Instrumentation and SLOs

| Signal | Example interpretation |
|---|---|
| Registry HTTP latency/error rate | Slow schema lookups, primary or auth issues |
| Schema lookup and serialization errors | Unknown IDs, wrong endpoint, registration drift |
| Compatibility rejection and policy changes | Proposed breaking changes or uncontrolled administration |
| Metadata topic health | ISR shrink, write failures, lag |
| Registry JVM heap/GC | Memory pressure or large metadata/index population |
| Exporter progress/failure | Schema replication readiness |
| Destination unknown-ID checks | Replicated data could become undecodable |
| Adapter validation/lookup failures | Bad contracts, unexpected data, identity issues |
| Consumer deserialization failure | Schema selection, framing, historical compatibility or corruption |
| Catalog crawl state | Data-discovery confidence and freshness |

Set targets with real workload measurements; for example, quantify the maximum tolerable metadata outage and time to recover from a cold application start. Exact JMX/Metrics names vary with component versions and configuration; discover actual MBeans and metric labels in your installed platform before building Prometheus/Grafana dashboards.

Do not label high-cardinality metrics with arbitrary customer identifiers or every record ID. Scope labels to contract/subject, environment, adapter release and approved failure category.

## 13.3 Incident runbook

| Observation | First diagnostic steps |
|---|---|
| Producer serialization fails after deployment | Confirm subject strategy, approved version, exact schema lookup, normalization and generated properties; check auth |
| Consumer reports unknown magic byte | Verify expected serialization format and producer; legacy JSON or raw bytes may not use Confluent framing |
| Consumer cannot find ID | Decode header only for diagnostic purpose, verify registry/context and DR sync, query ID API under correct identity |
| Consumer class/type mismatch | Check generated reader bindings, classpath, record name, subject strategy and reader configuration |
| Compatibility rejects additive field | Review defaults/nullability, referenced field changes, actual previous versions and mode |
| Service unreachable | DNS/route/TLS, readiness, primary, metadata broker ACL/health, certificate expiration |
| Startup works but historical replay fails | Test cold cache, old writer IDs and references, reader compatibility, archives |
| Wrong schema quietly selected | Stop affected processing; investigate registry/context and local client cache, verify source and destination ID mapping |
| Registry drift | Compare ledger vs exact responses, determine actor and affected consumers; freeze relevant promotion if necessary |
| Data is structurally valid but wrong | Investigate semantic mapping, units, ID crosswalk and domain validation, not just schema formats |

Catalog and CI tools should never auto-delete unknown schemas or weaken compatibility to clear an alert. Keep old artifacts, mappings and registry metadata needed for historic replay.

# 14. Visualizing enterprise data objects and dependencies

## 14.1 Why a graph?

The important enterprise relationships are not limited to schema references. For example:

- A CustomerRegistered event **represents** a change to the Customer business object.
- It is **serialized by** an Avro schema version.
- That version **belongs to** a subject and **references** another schema version.
- A topic **carries** the event contract.
- A producer **publishes to** that topic.
- A consumer **reads from** that topic.
- An adapter **maps** source fields to target fields.
- A domain **owns** the contract and a policy **governs** its use.
- A field **implements** a glossary term and has a sensitivity classification.
- A registry deployment **contains** a physical registration of a logical contract release.

These are different kinds of edges. An entity relationship, serialization dependency, application lineage and access policy cannot be represented accurately by one undifferentiated "connected to" line.

## 14.2 Four complementary views

### A. Business object model (conceptual)

```mermaid
erDiagram
    CUSTOMER ||--o{ REGISTRATION : has
    CUSTOMER ||--o{ ACCOUNT : owns
    ACCOUNT ||--o{ INVOICE : receives
    INVOICE ||--o{ PAYMENT : settles
```

Illustrative conceptual relationships, not a relational physical schema nor inferred Kafka relationships. This view explains business meaning and cardinality. Derive these relations from an approved domain model, not merely field names.

### B. Contract/reference graph (declared and version-aware)

```mermaid
flowchart LR
    S["InvoiceIssued subject v2"] -->|"REFERENCES"| M["Money subject v1"]
    S -->|"REPRESENTS"| I["Invoice business object"]
    S -->|"PREVIOUS_VERSION"| S1["InvoiceIssued subject v1"]
    R["RefundIssued subject v1"] -->|"REFERENCES"| M
    M -->|"REPRESENTS"| A["Currency amount glossary"]
    D["Billing domain"] -->|"OWNS"| S
    D -->|"OWNS"| R
```

If Money v2 changes precision or semantics, know exactly which parent versions still use Money v1. The change proposal's blast radius is a list of potentially affected contracts; it is not proof that those consumers already use v2.

### C. Application and pipeline lineage (declared + observed)

```mermaid
flowchart LR
    O["Oracle CRM"] --> C["CDC connector"]
    C --> R["Raw CRM topic"]
    R --> A["CRM domain adapter"]
    A --> E["CustomerRegistered topic"]
    E --> P["Pega case service"]
    E --> M["MuleSoft integration"]
    E --> K["Kafka Streams projection"]
    K --> T["Customer snapshot topic"]
    T --> B["Reporting"]
```

Kafka topic and consumer-group metadata can support observations about consumers and activity, but a consumer group alone does not prove business processing semantics, exact code version or field usage. Producer identity and field transformations generally need additional instrumentation, code/deployment manifests or application registration. Handle stale, inactive and undeclared workloads explicitly.

### D. Field-level mapping lineage

```mermaid
flowchart LR
    F1["CRM.transactionId"] -->|"requireNonBlank"| T1["Event.eventId"]
    F2["CRM.localCustomerCode"] -->|"identityCrosswalk"| T2["Event.customerId"]
    F3["CRM.acceptedAtEpochMillis"] -->|"epoch millis -> UTC instant"| T3["Event.registeredAt"]
    F4["CRM.stateCode"] -->|"approved enum map"| T4["Event.status"]
    C["Constant: legacy-crm"] --> T5["Event.sourceSystem"]
    T2 -->|"approved mapping"| X["Pega case.customerReference"]
```

This is the most useful visualization for a data-governance engineer reviewing a change to an enterprise object. It tells you how a field acquired its meaning, not just where a value traveled.

## 14.3 Metadata sources and provenance

| Source | Evidence it supplies | What it cannot prove alone |
|---|---|---|
| Registry API | Subjects, versions, format, IDs, references, policy | All enterprise business objects or consumers |
| Git contract manifest | Intended ownership, meanings, subjects, topics, access purpose | Actual installed/deployed state |
| Adapter mapping manifest | Field-level declared transformations | That this exact adapter is deployed |
| Git/deployment manifest | Intended application release and configured topics | All runtime activity |
| Kafka AdminClient | Topics/configs, consumer groups and offsets, permitted inventory | Every producer or exact field lineage |
| Kafka Connect REST API | Connector configs/status and connector metadata where exposed | Complete downstream semantics |
| Service telemetry | Observed reads/writes, transformations, runtime version | All uninstrumented flows |
| Business glossary / MDM | Governed meanings and conceptual object relationships | Technical deployment history |

Store provenance, observed timestamp, confidence, environment, effective time and authorization domain on every edge. Label declared, observed and inferred relationships distinctly. A missing observed edge may mean instrumentation is missing.

## 14.4 Recommended graph data model

Start with PostgreSQL if scope is moderate and the team already uses relational technology. Graph queries using recursive CTEs are enough for many use cases; retain the option to project into a graph database for complex path queries. Use stable logical identifiers and separate physical identities.

| Node type | Key |
|---|---|
| BusinessObject | governed business object URN |
| GlossaryTerm | glossary URN |
| LogicalContract | contract URN and major generation |
| ContractRelease | contract URN + semantic version + content digest |
| Registry | registered instance identifier |
| RegistrySubjectVersion | registry ID + context + subject + version |
| RegistrySchemaID | registry ID + context + integer ID |
| Field | contract release + fully qualified field path |
| KafkaTopic | broker cluster ID + topic identifier/incarnation |
| ApplicationRelease | approved application ID + version/digest |
| MappingRelease | adapter ID + version/digest |
| Policy / Team | authoritative ID |
| Environment | environment ID |

A subject version may map to one registry schema ID, and the same ID may be associated with several subject versions. Do not use just the numeric ID as the graph primary key. Topic identity should include cluster and incarnation (where available) because topic names can be deleted and recreated.

Suggested edge semantics:

| Edge | Direction |
|---|---|
| REFERS_TO | dependent subject version → referenced subject version |
| BINDS_SCHEMA_ID | subject version → local registry schema ID |
| REALIZES_RELEASE | physical subject version → logical contract release |
| HAS_FIELD | contract release → field |
| REPRESENTS | contract release → business object |
| OWNED_BY | asset → owner/team |
| IMPLEMENTS_TERM | field → glossary term |
| PUBLISHES_TO | app release → topic |
| CONSUMES_FROM | app release → topic |
| CARRIES | topic → contract release |
| MAPS_TO | source field → target field (mapping release and operation on edge) |
| DERIVED_FROM | derived asset → source asset |
| GOVERNED_BY | asset → policy |

Choose a canonical edge direction and use the appropriate traversal for impact vs lineage. For example, REFERS_TO points dependent → dependency; impact from a changed dependency traverses that direction in reverse. MAPS_TO follows data flow.

### PostgreSQL MVP

```sql
CREATE TABLE asset (
    asset_id text PRIMARY KEY,
    asset_type text NOT NULL,
    display_name text NOT NULL,
    environment_id text,
    classification text,
    attributes jsonb NOT NULL DEFAULT '{}'::jsonb,
    last_observed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE asset_edge (
    edge_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    from_id text NOT NULL REFERENCES asset(asset_id),
    to_id text NOT NULL REFERENCES asset(asset_id),
    edge_type text NOT NULL,
    evidence_kind text NOT NULL
        CHECK (evidence_kind IN ('DECLARED','OBSERVED','INFERRED')),
    evidence_ref text NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now(),
    valid_from timestamptz NOT NULL DEFAULT now(),
    valid_to timestamptz,
    attributes jsonb NOT NULL DEFAULT '{}'::jsonb,
    CHECK (valid_to IS NULL OR valid_to >= valid_from)
);

CREATE INDEX asset_edge_out ON asset_edge (from_id, edge_type);
CREATE INDEX asset_edge_in ON asset_edge (to_id, edge_type);
CREATE UNIQUE INDEX asset_edge_current
    ON asset_edge (from_id, to_id, edge_type, evidence_kind, evidence_ref)
    WHERE valid_to IS NULL;
CREATE INDEX asset_type_idx ON asset(asset_type);
CREATE INDEX asset_attrs_gin ON asset USING gin(attributes);
```

This is an intentionally small graph projection, not complete production catalog persistence. Keep source snapshots, release receipts, authorization rules and discovery-run status in separate tables. Use canonical composite keys or encoded opaque IDs, versioned metadata, a transaction per consistent ingestion unit, and appropriate constraints on valid edge/node types. Do not store unrestricted raw secret-bearing connector configurations.

Example recursive impact query: find currently active declared/observed schema-reference dependents of a changed subject version. The parameter `$1` is the stable asset ID of the dependency.

```sql
WITH RECURSIVE impact(node_id, depth, path) AS (
    SELECT $1::text, 0, ARRAY[$1::text]
    UNION ALL
    SELECT e.from_id,
           i.depth + 1,
           i.path || e.from_id
    FROM impact i
    JOIN asset_edge e ON e.to_id = i.node_id
    WHERE e.edge_type = 'REFERS_TO'
      AND e.valid_to IS NULL
      AND e.evidence_kind IN ('DECLARED','OBSERVED')
      AND NOT e.from_id = ANY(i.path)
      AND i.depth < 12
)
SELECT a.asset_id, a.display_name, min(i.depth) AS nearest_hops
FROM impact i
JOIN asset a ON a.asset_id = i.node_id
WHERE i.depth > 0
GROUP BY a.asset_id, a.display_name
ORDER BY nearest_hops, a.display_name;
```

Apply authorized traversal predicates to **each** node and edge, not just the final result. The query above demonstrates graph mechanics, not a production security boundary. A complete change-impact query must then follow release bindings, topics, consumers and mappings with the proper directions, time and environment filters. Cap path exploration and use indexes; branching path enumeration can be costly.

An optional graph database projection can express reference impact compactly (Neo4j/Cypher example):

```cypher
MATCH (d:RegistrySubjectVersion {assetId: $assetId})
MATCH (dependent:RegistrySubjectVersion)-[:REFERS_TO*1..8]->(d)
RETURN DISTINCT dependent.assetId, dependent.subject, dependent.version
ORDER BY dependent.subject, dependent.version
```

The projection should include only permitted, current edges (or explicitly constrain historical validity) and use tenant/authorization boundaries. Do not copy unrestricted governance metadata to a graph merely because access to the SQL database is controlled.

## 14.5 Collect the registry dependency graph with Java

The discovery service can obtain all active versions as follows. This sample uses Java 21's HttpClient and Jackson's JsonNode in a separate catalog-indexer module; add an explicitly pinned, approved Jackson Databind dependency. It illustrates the default context, lab HTTP only. For real deployments, configure secure HTTPS, workload authentication, context-aware paths, pagination where supported, bounded retries, and observation/error handling. An inventory job is not allowed to mutate the registry.

```java
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;

public final class RegistryDiscovery {
    public record SubjectVersion(String registry, String context,
                                 String subject, int version) {}
    public record ReferenceEdge(SubjectVersion from,
                                SubjectVersion to, String referenceName) {}
    public record Observation(SubjectVersion key, int schemaId,
                              String schemaType, List<ReferenceEdge> references) {}

    private final HttpClient client;
    private final ObjectMapper json = new ObjectMapper();
    private final String base;
    private final String registry;

    public RegistryDiscovery(String approvedBase, String registry) {
        this.base = approvedBase.replaceAll("/+$", "");
        this.registry = registry;
        this.client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
    }

    private static String segment(String input) {
        return URLEncoder.encode(input, StandardCharsets.UTF_8)
            .replace("+", "%20");
    }

    private JsonNode get(String path) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base + path))
            .timeout(Duration.ofSeconds(15))
            .header("Accept", "application/vnd.schemaregistry.v1+json")
            .GET().build();
        var resp = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200)
            throw new IllegalStateException(
                "Registry HTTP status " + resp.statusCode());
        return json.readTree(resp.body());
    }

    public List<Observation> scanDefaultContext() throws Exception {
        var out = new ArrayList<Observation>();
        JsonNode subjects = get("/subjects");
        if (!subjects.isArray()) throw new IllegalStateException("Bad subject list");

        for (JsonNode item : subjects) {
            // This lab accepts only unqualified default-context subjects.
            // Use explicit discovered contexts in production.
            String subject = item.asText();
            if (subject.startsWith(":.")) continue;
            String path = "/subjects/" + segment(subject) + "/versions";
            JsonNode versions = get(path);
            if (!versions.isArray())
                throw new IllegalStateException("Bad version list");

            for (JsonNode versionNode : versions) {
                int v = versionNode.asInt();
                if (v <= 0) throw new IllegalStateException("Bad version");
                JsonNode record = get(path + "/" + v);
                if (!record.hasNonNull("id") || !record.get("id").canConvertToInt())
                    throw new IllegalStateException("Missing schema ID");
                var from = new SubjectVersion(registry, ".", subject, v);
                var edges = new ArrayList<ReferenceEdge>();
                for (JsonNode ref : record.path("references")) {
                    String refSubject = ref.path("subject").asText();
                    int refVersion = ref.path("version").asInt();
                    if (refSubject.isBlank() || refVersion <= 0)
                        throw new IllegalStateException("Invalid reference");
                    if (refSubject.startsWith(":."))
                        throw new IllegalStateException("Context-aware resolution required");
                    var to = new SubjectVersion(
                        registry, ".", refSubject, refVersion);
                    edges.add(new ReferenceEdge(from, to, ref.path("name").asText()));
                }
                out.add(new Observation(from, record.get("id").asInt(),
                    record.path("schemaType").asText("AVRO"), List.copyOf(edges)));
            }
        }
        return List.copyOf(out);
    }
}
```

Production improvements:

1. Resolve all registry endpoints from an allow-listed platform configuration. Never concatenate arbitrary discovered service URLs or follow untrusted schema references.
2. Explicitly enumerate contexts and qualify subjects/ID lookups according to the documented context syntax and security model. Do not flatten them. This sample rejects cross-context references because it cannot resolve them.
3. Use snapshot/crawl run IDs and timestamps. Schema history can change during enumeration; retry/reconcile and mark incomplete runs. Do not retire an unobserved node after a partial crawl.
4. Bound response sizes, concurrency, depth and retries to protect the registry and indexer. Avoid logging full schema content.
5. Store reference edges and verify reverse dependencies through `referencedby`, then expand IDs through `/schemas/ids/{id}/versions` using appropriate context. Distinguish direct dependencies from recursive impact.
6. Parse field trees with format-aware schema parsers, respecting reusable/recursive type definitions and versioned references.
7. Enrich with approved Git manifests and deployment evidence; explicit correlation is superior to fuzzy name matching.
8. Preserve metadata/rules and classification under access control. Diff snapshots and emit a governance finding when observed state diverges from approved releases.

## 14.6 User interface for architects and data stewards

A robust discovery UI should provide:

- **Search:** by business term, object, field, subject, schema ID (with context), topic, team, domain, adapter, application, environment and release.
- **Object detail:** definition, authority, classification, owners, lifecycle, glossary, contracts, applications and sources.
- **Version comparison:** schema diff, compatibility results, semantic-change notes, exact environment registration history and reference-version changes.
- **Impact analysis:** choose a proposed field/contract change and traverse structural dependencies and downstream mappings; distinguish verified usage from inferred or declared usage.
- **Environment comparison:** local IDs and versions next to a stable logical release; detect mismatches, missing registrations, policy differences and stale observations.
- **Graph controls:** select graph layer, environment, direction, edge types, depth and evidence confidence; lazy-expand neighborhoods rather than render the entire enterprise.
- **Field-level view:** display a side-by-side source and target field table with mapping operation, lossiness, default and policy warning.
- **Review workflow:** show proposed mapping and contract changes with affected teams, approval history and test evidence.
- **Export:** Mermaid/SVG or JSON/CSV for an authorized view; apply access rules to exported metadata too.

Use domain-clustered force layouts for exploration, directed left-to-right layouts for pipelines, and hierarchical layouts for contract references. Color by node type or classification only when accessible and consistent; pair color with labels and line styles. A searchable table is crucial when graphs exceed a few dozen visible nodes.

Practical technology choices: React + Cytoscape.js for interactive relation graphs, ELK for hierarchical layouts, Mermaid for architecture-as-code, PostgreSQL for catalog/recursive queries. For graph-heavy analytics, consider Neo4j as a projected graph store. Evaluate OpenMetadata and DataHub if buying/adopting a catalog is preferable to building the full governance system. OpenLineage is an interoperability specification for lineage evidence rather than a replacement Schema Registry.

Confluent Cloud's Stream Lineage/Stream Catalog offer integrated governance capabilities in Cloud; they should not be assumed to be available on a self-managed 7.9 installation. Control Center can support schema and topic administration, but it is not the complete conceptual and field-level enterprise graph described here.

# 15. GovDiscovery suggested reference architecture

## 15.1 Layered components

```mermaid
flowchart TB
    UI["React discovery and governance UI"] --> API["Spring Boot catalog API"]
    API --> ID["OIDC / governed authorization"]
    API --> PG["PostgreSQL catalog + versioned graph"]
    API --> WF["Change impact and review"]
    WF --> PG

    SR["Schema Registry environments"] --> IDX["Registry indexer"]
    K["Kafka Admin metadata"] --> IDX
    CO["Connector inventory / deployment metadata"] --> IDX
    IDX --> PG
    G["Git contract sources + mapping plans"] --> PAR["Contract parser and policy engine"]
    PAR --> PG
    PAR --> GEN["Java adapter generator"]
    GEN --> J["Artifact repository"]
    J --> AP["Application adapters"]
    PAR --> PROM["Approval-gated promotion service"]
    PROM --> SR
    PROM --> PG
    AP --> TEL["Operational evidence"]
    TEL --> PG
```

Treat the promotion service as a separate privileged deployment, not an endpoint on a broadly accessible catalog application. A read-only indexer and graph API must have no authority to register or delete schemas.

### Service responsibilities

| Component | Responsibilities |
|---|---|
| registry-inventory | Enumerate registered subjects, versions, IDs, references, effective policy; capture observations |
| contract-catalog | Govern logical contract ID, releases, owners, business objects and glossary |
| graph-projection | Materialize structural, semantic and operational edges with provenance |
| mapping-compiler | Parse approved mapping DSL, validate and generate Java interfaces/lineage |
| policy-engine | Validate names, field coverage/classification, allowed operations, compatibility expectations |
| promotion-service | Reconcile approved artifacts to target environments; record verified receipts |
| impact-analysis | Traverse permitted graph edges, identify owners and dependencies, report uncertainty |
| delivery-evidence | Retain test runs, artifact digests, approval references and observed deployment states |

For an initial version, implement these as well-separated Spring Boot modules in a modular monolith (PostgreSQL, Flyway, Actuator, Micrometer/OpenTelemetry, OIDC). The separately privileged promotion worker can be deployed independently from day one. A registry indexer can also be an independent scheduled worker if scanning volume or trust boundaries justify it. Avoid premature microservice sprawl.

## 15.2 Suggested API resources

```text
GET  /api/business-objects/{objectId}
GET  /api/contracts/{contractId}/releases
GET  /api/registries/{registryId}/subjects
GET  /api/registrations/{registrationId}
GET  /api/graph/neighborhood?root=...&depth=2&environment=...
GET  /api/impact?assetId=...&changeType=...
GET  /api/drift?environment=production
GET  /api/mappings/{mappingId}/releases
POST /api/change-assessments
POST /api/mapping-validation
```

All endpoints should enforce RBAC/ABAC and authorized environment/asset scope. A public-facing graph query must have depth, expansion and response-size limits. Use an explicit API DTO rather than exposing underlying JPA entities. Keep discovery results paginated; use asynchronous jobs for expensive scans, diffs and adapter generation with artifacts accessible only to authorized users.

### Additional design decisions

- Use stable opaque identifiers for URL paths and retain composite registry identities in a relational model.
- Support optimistic locking for steward-edited manifests, and append-only/versioned records for approved releases.
- Use Flyway migrations, integrity constraints and independent historical observations.
- Track scan status (success/partial/failed) per registry/context and expose freshness to users.
- Avoid storing credentials in the catalog; configure endpoint identity and secrets at deployment time.
- Separate business metadata from physical environments so questions such as "what is Customer?" do not generate four near-identical business objects for dev and production.
- Import no event payloads by default. The discovery service should function with registry metadata, topic topology, mapping specifications and approved operational signals.

# 16. Implementation roadmap and exercises

## 16.1 Suggested phased delivery

| Phase | Implementation | Acceptance criteria |
|---|---|---|
| 1. Contract foundation | Lab registry, Avro sample, conventions, compatibility policy | Produce/read v1/v2; demonstrate a rejected change; documented deployment order |
| 2. Schema-as-code | Git manifests, Maven generation, PR checks, environment promotion | Immutable artifact and verified registry receipt; no production auto-registration |
| 3. Governance inventory | Registry crawler, catalog, owners and classifications | Search exact subject/context/version; identify missing stewardship; partial scans visible |
| 4. Dependency graph | Version-specific references and logical bindings, impact API/UI | Correct reverse-dependency query and authorized graph expansion |
| 5. Adapter compiler | Mapping DSL, validation, MapStruct, test fixtures and lineage | Approved mapping generates tested and reproducible artifact; new field triggers review |
| 6. Enterprise topology | Topic/application/connector sources, operational evidence, drift | Display declared vs observed lineage and multi-env release comparisons |
| 7. Resiliency and security | Least privilege, audits, recovery exercise, export governance | Demonstrate ID-correct replicated replay and tested failback; permission isolation |

Starting with the inventory and reference graph allows GovDiscovery to support your existing Kafka teams without waiting for every team to adopt a canonical object model or custom adapter compiler.

## 16.2 Hands-on learning sequence

1. Register v1 of CustomerRegistered, set BACKWARD_TRANSITIVE, add the v2 nullable field and verify actual v1/v2 Java reader behavior.
2. Attempt a required field addition with no default. Explain why registration fails, using writer/reader direction.
3. Reproduce the non-transitive v1/v2/v3 scenario, then contrast BACKWARD and BACKWARD_TRANSITIVE in separate test subjects.
4. Register Money and InvoiceIssued with a pinned reference. Use referencedby and ID-to-versions APIs to build a dependency graph.
5. Compile the generated Avro class, run the legacy CRM adapter tests, add a target field, and observe coverage failure until a mapping decision is recorded.
6. Deploy the same artifact to two isolated registries where IDs differ. Demonstrate why direct byte-copying is unsafe without the correct ID mapping.
7. Model a compatible change with different business meaning (e.g., unit conversion). Write a policy/mapper test that rejects it even if Schema Registry accepts it.
8. Build a PostgreSQL graph projection and show a change-impact query from Money through InvoiceIssued to a downstream app using declared topic bindings.
9. Simulate a registry outage with a warm client and a cold client; measure behavior without silently bypassing the registry.
10. In a separate authorized lab, rehearse the supported Schema Linking flow and verify new and historical writer schemas at the receiving site before enabling replicated consumer processing.

## 16.3 Enterprise readiness checklist

- [ ] Every production interface has a governed logical contract ID, domain, owner and classification.
- [ ] Subject naming, key semantics, context, reference policy and evolution rules documented.
- [ ] Schema-as-code repo preserves approved history and CI checks compatibility against it.
- [ ] Runtime registration disabled and privileges restricted where supported.
- [ ] All contract bindings and adapters use pinned, testable versions.
- [ ] Transformation plans specify nontrivial semantics, failures and idempotency.
- [ ] Replay and mixed-version application tests run before releases.
- [ ] Per-environment registration ledger, artifact digest and release evidence captured.
- [ ] Multi-datacenter design guarantees correct writer schema ID interpretation for copied data.
- [ ] Secure metadata store, auth, certificate lifecycle and monitoring tested.
- [ ] Catalog graph includes version-specific references, topic bindings, mapping edges and provenance.
- [ ] Projection and query authorization prevent metadata disclosure.
- [ ] Retirement, rollback, backup and recovery exercises completed.
- [ ] Feasibility of licensed capabilities and supported clients confirmed on installed platform.

# 17. Learn more and suggested next prompts

## Core references (Confluent Platform 7.9)

The Confluent links below are version-scoped where possible, so they do not inadvertently assume features introduced in later platform releases.

- [Schema Registry concepts](https://docs.confluent.io/platform/7.9/schema-registry/fundamentals/index.html)
- [Format, serializer, subject naming and wire format](https://docs.confluent.io/platform/7.9/schema-registry/fundamentals/serdes-develop/overview.html)
- [Schema evolution and compatibility](https://docs.confluent.io/platform/7.9/schema-registry/fundamentals/schema-evolution.html)
- [REST API reference](https://docs.confluent.io/platform/7.9/schema-registry/develop/api.html)
- [Avro serializers/deserializers](https://docs.confluent.io/platform/7.9/schema-registry/fundamentals/serdes-develop/serdes-avro.html)
- [Data contracts and rules](https://docs.confluent.io/platform/7.9/schema-registry/fundamentals/data-contracts.html)
- [Schema Registry Maven plugin](https://docs.confluent.io/platform/7.9/schema-registry/develop/maven-plugin.html)
- [Schema Linking](https://docs.confluent.io/platform/7.9/schema-registry/schema-linking-cp.html)
- [Server configuration](https://docs.confluent.io/platform/7.9/schema-registry/installation/config.html)
- [Schema Registry security plugin](https://docs.confluent.io/platform/7.9/confluent-security-plugins/schema-registry/install.html)
- [Schema Registry ACL authorizer](https://docs.confluent.io/platform/7.9/confluent-security-plugins/schema-registry/authorization/sracl_authorizer.html)
- [Broker-side schema validation](https://docs.confluent.io/platform/7.9/schema-registry/schema-validation.html)
- [Confluent Cloud Stream Lineage (Cloud-specific)](https://docs.confluent.io/cloud/current/stream-governance/stream-lineage.html)
- [Confluent Schema Registry open-source repository](https://github.com/confluentinc/schema-registry)

## Standards and tools

- [Apache Avro specification](https://avro.apache.org/docs/1.11.4/specification/)
- [Protocol Buffers language documentation](https://protobuf.dev/programming-guides/proto3/)
- [JSON Schema learning reference](https://json-schema.org/understanding-json-schema/)
- [MapStruct reference](https://mapstruct.org/documentation/stable/reference/html/)
- [Spring for Apache Kafka](https://docs.spring.io/spring-kafka/reference/)
- [OpenLineage](https://openlineage.io/docs/)
- [OpenMetadata](https://open-metadata.org/)
- [DataHub](https://datahubproject.io/)
- [Cytoscape.js](https://js.cytoscape.org/)
- [Eclipse Layout Kernel](https://eclipse.dev/elk/)
- [PostgreSQL recursive queries](https://www.postgresql.org/docs/current/queries-with.html)
- [Mermaid documentation](https://mermaid.js.org/)

## Suggested follow-up prompts

1. "Build a complete Java 21 Spring Boot multi-module Schema Registry discovery application with PostgreSQL/Flyway, versioned catalog data model, REST endpoints, fixtures and Testcontainers integration tests."
2. "Design a declarative adapter mapping language that compiles into MapStruct interfaces and generated Avro producers, validates field-level semantics and emits lineage records."
3. "Implement a schema promotion CLI for Confluent Platform 7.9 that handles references, compatibility, context-aware lookup, normalization, release receipts and dry run."
4. "Design an active/passive and active/active Schema Registry DR strategy for two on-prem OpenShift Kafka clusters, including ID-preserving replication and detailed failover verification."
5. "Build an interactive React/Cytoscape enterprise data lineage application with business object, schema version, field mapping, application and environment views."
6. "Create an enterprise schema governance standard for Kafka onboarding, including RACI, reusable types, subject policies, compatibility gates, producer/consumer agreements and exception procedures."

---

## Notes on implementation and validation

This guide is an architecture and implementation reference, not an installed or fully production-tested application. The business entities and events are synthetic examples; GovDiscovery is used as an illustrative naming boundary. The Java sample assumes the example files are assembled into the described Maven project and that a compatible Kafka/Schema Registry environment and dependencies are available. Code fragments in other sections demonstrate specific concepts and need to be integrated into their respective modules. The adapter-generation pipeline, promotion scripts and catalog are proposed components, not bundled implementations. Test client/serializer versions, licensed features, context behavior, security configuration, generated code and failover against the exact installed Confluent distribution. The diagrams are Markdown Mermaid source and require a renderer that supports Mermaid.

**Validation performed:** all 17 contents links and code-fence boundaries were checked; standalone JSON, YAML, XML and Bash examples were syntax-checked (not executed against a cluster). The full Java/Maven example and diagrams were not compiled/rendered end-to-end in the authoring environment; Maven and the Java compiler were unavailable. In particular, run the included tests on your Fedora development workstation and use a matching Platform 7.9 integration environment before adapting the code for production.

