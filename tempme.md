
## Technical References

Source files include inline links to relevant APIs, protocols, and standards for context on implementation decisions.

The documentation below outlines the project's broader technical foundation.

| Technology | Documentation |
|---|---|
| Python | [Python 3.12 Documentation](https://docs.python.org/3.12/) |
| RIPE RIS Live | [RIS Live API Manual](https://ris-live.ripe.net/manual/) |
| HTTPX | [HTTPX Documentation](https://www.python-httpx.org/) |
| Apache Kafka | [Apache Kafka Documentation](https://kafka.apache.org/documentation/) |
| Confluent Kafka Python | [Python Client API](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html) |
| librdkafka | [Configuration Properties](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |
| Psycopg | [Psycopg 3 Documentation](https://www.psycopg.org/psycopg3/docs/) |
| PostgreSQL | [PostgreSQL 18 Documentation](https://www.postgresql.org/docs/18/) |


## Related Implementations and Further Reading

Key references consulted for design insights and inspiration (added post-deployment for further reading and comparison). All implementations were first prototyped interactively in a REPL and then written from scratch into the final modules—no third-party code was copied into RouteWatch.

### Conceptual Background and Learning Resources

In addition to official documentation and reference implementations, the following resources informed the idiomatic Python style and core Apache Kafka concepts used in RouteWatch:

- **Python coding style & idioms:** [MathByte Academy](https://mathbyteacademy.com/) — informed the idiomatic Python syntax and development patterns applied across the project.
- **Apache Kafka concepts:**
  - TechWorld with Nana — [Kafka Tutorial for Beginners | Everything you need to get started](http://www.youtube.com/watch?v=QkdkLdMBuL0) (core architecture, topics, partitions, consumer groups, and KRaft)
  - TechWorld with Nana — [Kafka Crash Course - Hands-On Project](http://www.youtube.com/watch?v=B7CwU_tNYIE) (Docker Compose KRaft setup and Python producer/consumer workflow)
  - Confluent, an IBM Company — [What is Apache Kafka®?](http://www.youtube.com/watch?v=06iRM1Ghr1k) (distributed log model, event-driven architecture, Kafka Connect, and Streams)
  - KodeKloud — [Apache Kafka Explained in 6 Mins](http://www.youtube.com/watch?v=5dmQxG-2pgQ) (producer acknowledgements, topic segregation, brokers, and consumer pull model)


### Data Acquisition

#### HTTPX - Incremental Line Decoding

- Source: [HTTPX _decoders.py](https://github.com/encode/httpx/blob/master/httpx/_decoders.py)
- Relevant implementation: `LineDecoder`
- Related RouteWatch file: `stream.py`
- Licence: [BSD-3-Clause](https://github.com/encode/httpx/blob/master/LICENSE.md)

Demonstrates incremental line reconstruction, buffering of incomplete chunks and handling of line boundaries in streamed responses.


#### rislive_py - Python RIS Live Client

- Source: [kiraum/rislive_py](https://github.com/kiraum/rislive_py/blob/main/rislive.py)
- Relevant implementations: `start_streaming()`, `_get_ris_params()`
- Related RouteWatch file: `source.py`
- Licence: [AGPL-3.0](https://github.com/kiraum/rislive_py/blob/main/LICENSE)

Demonstrates RIS Live subscription construction, JSON serialization, collector filtering and continuous acquisition using WebSockets.


#### rislive - Alternative RIS Live Collector

- Source: [ipchama/rislive](https://github.com/ipchama/rislive/blob/master/RipeRisStreamer.py)
- Relevant implementations: `start_streaming()`, `_get_ris_params()`
- Related RouteWatch file: `source.py`
- Licence: [GPL-3.0](https://github.com/ipchama/rislive/blob/master/LICENSE)

Provides an alternative approach to RIS Live acquisition and separation of subscription configuration, streaming and downstream processing.


### Kafka Publishing and Acquisition Reliability

#### Confluent Kafka Python - Producer Example

- Source: [examples/producer.py](https://github.com/confluentinc/confluent-kafka-python/blob/master/examples/producer.py)
- Related RouteWatch file: `publisher.py`
- Copyright: 2016 Confluent Inc.
- Licence: [Apache-2.0](https://github.com/confluentinc/confluent-kafka-python/blob/master/LICENSE)

Demonstrates asynchronous message production, delivery callbacks, producer polling, queue saturation handling and flushing pending messages.


#### urllib3 - Retry and Backoff Implementation

- Source: [urllib3/util/retry.py](https://github.com/urllib3/urllib3/blob/main/src/urllib3/util/retry.py)
- Relevant implementations:
  - `parse_retry_after()`
  - `get_retry_after()`
  - `get_backoff_time()`
  - `sleep_for_retry()`
  - `sleep()`
- Related RouteWatch file: `collector.py`
- Copyright: 2008-2020 Andrey Petrov and contributors.
- Licence: [MIT](https://github.com/urllib3/urllib3/blob/main/LICENSE.txt)

Demonstrates HTTP Retry-After parsing, retry delay calculation,
exponential backoff and configurable retry limits.


### Kafka Consumption and Raw Persistence

#### Confluent Kafka Python - Consumer Examples

- Sources:
  - [examples/consumer.py](https://github.com/confluentinc/confluent-kafka-python/blob/master/examples/consumer.py)
  - [examples/context_manager_example.py](https://github.com/confluentinc/confluent-kafka-python/blob/master/examples/context_manager_example.py)
- Related RouteWatch file: `consumer.py`
- Copyright: 2016 Confluent Inc.
- Licence: [Apache-2.0](https://github.com/confluentinc/confluent-kafka-python/blob/master/LICENSE)

Demonstrate consumer configuration, topic subscription, message
processing, offset management, exception handling and resource
cleanup using context managers.


#### Confluent PostgreSQL JDBC Sink Connector

- Documentation: [PostgreSQL Sink Connector](https://docs.confluent.io/cloud/current/connectors/cc-postgresql-sink.html)
- Related RouteWatch file: `raw.py`
- Relevant configuration: `pk.mode=kafka`

Provides a comparable approach to identifying persisted Kafka records
using the topic, partition and offset as a composite primary key.
RouteWatch additionally includes the Kafka cluster identifier.


#### Kafka Testing Tutorial

- Repository: [drbothen/kafka-testing-tutorial](https://github.com/drbothen/kafka-testing-tutorial)
- Source: [processor.py](https://github.com/drbothen/kafka-testing-tutorial/blob/main/src/alert_pipeline/processor.py)
- Relevant implementations:
  - `_ensure_schema()`
  - `_flush_db_batch()`
  - `_flush_and_commit()`
- Related RouteWatch files: `raw.py`, `worker.py`
- Licence: MIT, as declared in the repository README.

Demonstrates Kafka and PostgreSQL integration, batch persistence,
parameterized SQL, conflict handling and database commits before
Kafka offset commits.


#### Idempotent Consumer Pattern

- Article: [Handling duplicate messages using the Idempotent Consumer Pattern](https://microservices.io/post/microservices/patterns/2020/10/16/idempotent-consumer.html)
- Author: Chris Richardson
- Published: October 2020
- Related RouteWatch files: `raw.py`, `worker.py`

Explains duplicate message delivery, idempotent persistence and the
relationship between database transactions and message acknowledgement
in at-least-once delivery systems.


### Data Cleaning and Transformation

#### CAIDA PyBGPStream - AS Path Analysis

- Source: [examples/topology.py](https://github.com/CAIDA/pybgpstream/blob/master/examples/topology.py)
- Additional resource: [PyBGPStream Tutorials](https://dev.bgpstream.caida.org/docs/tutorials/pybgpstream)
- Related RouteWatch file: `transform.py`
- Copyright: 2015 The Regents of the University of California.
- Licence: [BSD-2-Clause](https://github.com/CAIDA/pybgpstream/blob/master/LICENSE)

Demonstrates AS path extraction, processing individual autonomous system
numbers and collapsing consecutive ASN repetitions when constructing
AS-level network topology.


#### PostgreSQL-based Idempotency Keys

- Article: [Implementing Stripe-like Idempotency Keys in Postgres](https://brandur.org/idempotency-keys)
- Author: Brandur Leach
- Published: October 2017
- Related RouteWatch file: `clean_storage.py`

Explores persistent idempotency identifiers, atomic processing phases, concurrency management, processing outcomes and the detection of inconsistent replay parameters.

Although the article focuses on API request processing, the underlying reliability considerations are relevant to versioned data transformation and replay-safe persistence.


## Protocol Specifications and Standards

RouteWatch processes observational BGP data obtained from RIPE RIS Live. The following specifications provide context for interpreting message structures, routing attributes and derived features.

| Specification | Description | Relevance |
|---|---|---|
| [NDJSON Specification](https://github.com/ndjson/ndjson-spec) | Newline-delimited JSON | Stream framing and message reconstruction |
| [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html) | HTTP Semantics | HTTP Retry-After handling |
| [RFC 4271](https://www.rfc-editor.org/rfc/rfc4271.html) | Border Gateway Protocol 4 | BGP UPDATE messages, AS paths and origin attributes |
| [RFC 1997](https://www.rfc-editor.org/rfc/rfc1997.html) | BGP Communities Attribute | Standard BGP communities |
| [RFC 6793](https://www.rfc-editor.org/rfc/rfc6793.html) | BGP Support for Four-Octet AS Numbers | 32-bit ASN representation |
| [RFC 6996](https://www.rfc-editor.org/rfc/rfc6996.html) | Autonomous System Reservation for Private Use | Private ASN detection |
| [RFC 7999](https://www.rfc-editor.org/rfc/rfc7999.html) | BLACKHOLE Community | Blackhole community identification |
| [RFC 9774](https://www.rfc-editor.org/rfc/rfc9774.html) | Deprecation of AS_SET and AS_CONFED_SET | Interpretation of AS_SET in observational BGP data |

Protocol specifications describe the underlying networking semantics. RouteWatch-specific validation rules, normalization decisions and derived features are not necessarily prescribed by these specifications.


## Acknowledgements and Third-Party Licensing

Thanks to the maintainers, contributors, and authors behind the libraries, documentation, protocol specifications, and related projects that informed RouteWatch—in particular RIPE NCC (RIS Live), Python, Apache Kafka, Confluent and librdkafka, HTTPX, urllib3, Psycopg, PostgreSQL, CAIDA (PyBGPStream), and the independent developers and authors listed above.

Installed dependencies remain governed by their respective licenses. If any third-party code is incorporated or adapted in future contributions, its original copyright notices and license conditions must be retained.

Related implementations (with licenses where identifiable) were reviewed for design insights and inspiration—no third-party code was copied into RouteWatch.

Installed dependencies remain governed by their respective licenses.

If any third-party code is incorporated or adapted, its original copyright notices and license conditions must be retained.
