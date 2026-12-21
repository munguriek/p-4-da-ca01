# RouteWatch

Programming for Data Analysis, continuous assessment 1, Dublin Business School.

RouteWatch streams live BGP update messages from [RIPE RIS Live](https://ris-live.ripe.net/) through Kafka into PostgreSQL. Every message is kept unchanged in a raw table, then cleaned into typed rows: one for each prefix a message announces or withdraws.

> **Change of project, 21 November 2026.** This repository first held airdeall, a larger pipeline for OpenTelemetry Demo telemetry and the GitLab.com production tracker. It could not be finished by the deadline, so the work moved to RouteWatch. airdeall's code and history are on the [`airdeall` branch](https://github.com/munguriek/p-4-da-ca01/tree/airdeall).

## How data flows

```text
RIS Live HTTP stream (collector rrc21, UPDATE messages)
  → scripts/collect_routewatch.py     → Kafka topic routewatch.ris.raw
  → scripts/consume_routewatch_raw.py → routewatch_raw.messages, as received
  → scripts/clean_routewatch.py       → routewatch_clean.prefix_events, one row per prefix action
                                        routewatch_clean.processing, one status row per raw message
```

The raw consumer commits each batch to PostgreSQL before it commits the Kafka offsets, and every insert skips rows already stored, so any step can stop and rerun without losing or duplicating data.

## Run it

You need Docker with Compose, and Python 3.12 or later.

```sh
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env    # then fill in the three values it leaves blank
docker compose -f compose.routewatch.yaml up -d --wait
bash scripts/create_routewatch_topics.sh
python scripts/init_routewatch_db.py
python scripts/collect_routewatch.py           # RIS Live into Kafka, until stopped
python scripts/consume_routewatch_raw.py       # Kafka into the raw table, until stopped
python scripts/clean_routewatch.py --follow    # raw into the clean tables, until stopped
```

To compare the clean tables with raw:

```sh
docker compose -f compose.routewatch.yaml exec -T routewatch-db \
  psql -U routewatch -d routewatch < scripts/audit_routewatch_clean.sql
```

## Web UI

A small read-only web UI has two pages. **How it works** explains the pipeline in nine short animations that can be paused, rewound and replayed; its examples use addresses and AS numbers reserved for documentation. **The data** draws the pipeline as a line, shows the raw and clean tables side by side, traces any clean row back to the raw message and Kafka offset it came from, and describes the Kafka topic and the raw consumer's progress. It uses Python's standard-library HTTP server and plain JavaScript, with no web framework.

```sh
python scripts/init_routewatch_ui_role.py   # once, and again after changing the UI password
python scripts/serve_routewatch_ui.py       # then open http://127.0.0.1:8765/
```

The UI connects to PostgreSQL as its own role, which can only read, and it listens on 127.0.0.1. On a server, reach it through an SSH tunnel rather than opening the port.

## Containers and deployment

One image runs every service; `compose.app.yaml` adds the collector, raw consumer, cleaner and UI, and two one-off jobs that create the topic, the raw table and the UI's role, to the Kafka and PostgreSQL in `compose.routewatch.yaml`. To run it all in containers instead of the scripts above (not both at once):

```sh
docker build -t routewatch:local .
docker compose -f compose.routewatch.yaml -f compose.app.yaml up -d --wait
```

Every push runs CI, including the image checked end to end with synthetic messages. A merge into `main` publishes the image and, after approval, deploys it to a Google Cloud VM, where it is checked against live data and rolled back if the checks fail. [docs/deploy.md](docs/deploy.md) covers the setup and day-to-day operation.

## Tests

```sh
pytest -m "not integration"                          # unit tests; nothing needs to run
ROUTEWATCH_RUN_INTEGRATION=1 pytest -m integration   # needs the stack, the topic and the raw table
```

## Data

RIS Live is a public service of the RIPE NCC: the routing data comes from the [RIPE NCC Routing Information Service (RIS)](https://www.ripe.net/ris), which the UI credits on every page. The collector names itself in the stream URL (`client=routewatch`). BGP updates describe networks and routes, not people. Collected data stays out of Git: the repository holds code, documentation and small synthetic test fixtures.

## Technical References

Source files include inline links to relevant APIs, protocols, and standards for context on implementation decisions. The documentation below outlines the project's broader technical foundation.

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

- **Python coding style & idioms:** [MathByte Academy](https://mathbyteacademy.com/) — informed the idiomatic Python syntax and development patterns applied across the project.
- **Apache Kafka concepts:**
  - TechWorld with Nana — [Kafka Tutorial for Beginners | Everything you need to get started](http://www.youtube.com/watch?v=QkdkLdMBuL0) (core architecture, topics, partitions, consumer groups, and KRaft)
  - TechWorld with Nana — [Kafka Crash Course - Hands-On Project](http://www.youtube.com/watch?v=B7CwU_tNYIE) (Docker Compose KRaft setup and Python producer/consumer workflow)
  - Confluent, an IBM Company — [What is Apache Kafka®?](http://www.youtube.com/watch?v=06iRM1Ghr1k) (distributed log model, event-driven architecture, Kafka Connect, and Streams)
  - KodeKloud — [Apache Kafka Explained in 6 Mins](http://www.youtube.com/watch?v=5dmQxG-2pgQ) (producer acknowledgements, topic segregation, brokers, and consumer pull model)


### Data Acquisition

#### HTTPX — Incremental Line Decoding
- Source: [HTTPX _decoders.py](https://github.com/encode/httpx/blob/master/httpx/_decoders.py) (`LineDecoder`)
- Related file: `stream.py`
- License: [BSD-3-Clause](https://github.com/encode/httpx/blob/master/LICENSE.md)

Incremental line reconstruction, incomplete chunk buffering, and line-boundary handling for streamed responses.

#### rislive_py — Python RIS Live Client
- Source: [kiraum/rislive_py](https://github.com/kiraum/rislive_py/blob/main/rislive.py) (`start_streaming()`, `_get_ris_params()`)
- Related file: `source.py`
- License: [AGPL-3.0](https://github.com/kiraum/rislive_py/blob/main/LICENSE)

RIS Live subscription construction, JSON serialization, collector filtering, and continuous WebSocket acquisition.

#### rislive — Alternative RIS Live Collector
- Source: [ipchama/rislive](https://github.com/ipchama/rislive/blob/master/RipeRisStreamer.py) (`start_streaming()`, `_get_ris_params()`)
- Related file: `source.py`
- License: [GPL-3.0](https://github.com/ipchama/rislive/blob/master/LICENSE)

Alternative approach to RIS Live acquisition and separating subscription config, streaming, and downstream processing.


### Kafka Publishing and Acquisition Reliability

#### Confluent Kafka Python — Producer Example
- Source: [examples/producer.py](https://github.com/confluentinc/confluent-kafka-python/blob/master/examples/producer.py)
- Related file: `publisher.py`
- Copyright: 2016 Confluent Inc. | License: [Apache-2.0](https://github.com/confluentinc/confluent-kafka-python/blob/master/LICENSE)

Asynchronous message production, delivery callbacks, polling, queue saturation handling, and flushing pending messages.

#### urllib3 — Retry and Backoff Implementation
- Source: [urllib3/util/retry.py](https://github.com/urllib3/urllib3/blob/main/src/urllib3/util/retry.py) (`parse_retry_after()`, `get_retry_after()`, `get_backoff_time()`, `sleep_for_retry()`, `sleep()`)
- Related file: `collector.py`
- Copyright: 2008–2020 Andrey Petrov and contributors | License: [MIT](https://github.com/urllib3/urllib3/blob/main/LICENSE.txt)

HTTP `Retry-After` parsing, delay calculation, exponential backoff, and configurable retry limits.


### Kafka Consumption and Raw Persistence

#### Confluent Kafka Python — Consumer Examples
- Sources: [examples/consumer.py](https://github.com/confluentinc/confluent-kafka-python/blob/master/examples/consumer.py), [examples/context_manager_example.py](https://github.com/confluentinc/confluent-kafka-python/blob/master/examples/context_manager_example.py)
- Related file: `consumer.py`
- Copyright: 2016 Confluent Inc. | License: [Apache-2.0](https://github.com/confluentinc/confluent-kafka-python/blob/master/LICENSE)

Consumer configuration, topic subscription, offset management, exception handling, and context-manager cleanup.

#### Confluent PostgreSQL JDBC Sink Connector
- Documentation: [PostgreSQL Sink Connector](https://docs.confluent.io/cloud/current/connectors/cc-postgresql-sink.html) (`pk.mode=kafka`)
- Related file: `raw.py`

Composite primary key pattern using topic, partition, and offset (RouteWatch also includes the Kafka cluster identifier).

#### Kafka Testing Tutorial
- Source: [drbothen/kafka-testing-tutorial](https://github.com/drbothen/kafka-testing-tutorial) — [processor.py](https://github.com/drbothen/kafka-testing-tutorial/blob/main/src/alert_pipeline/processor.py) (`_ensure_schema()`, `_flush_db_batch()`, `_flush_and_commit()`)
- Related files: `raw.py`, `worker.py`
- License: MIT (as declared in the repository README)

Batch persistence, parameterized SQL, conflict handling, and committing database writes before Kafka offsets.

#### Idempotent Consumer Pattern
- Article: [Handling duplicate messages using the Idempotent Consumer Pattern](https://microservices.io/post/microservices/patterns/2020/10/16/idempotent-consumer.html) — Chris Richardson (Oct 2020)
- Related files: `raw.py`, `worker.py`

Duplicate delivery, idempotent persistence, and coordinating database transactions with message acknowledgement in at-least-once systems.


### Data Cleaning and Transformation

#### CAIDA PyBGPStream — AS Path Analysis
- Source: [examples/topology.py](https://github.com/CAIDA/pybgpstream/blob/master/examples/topology.py) | [PyBGPStream Tutorials](https://dev.bgpstream.caida.org/docs/tutorials/pybgpstream)
- Related file: `transform.py`
- Copyright: 2015 The Regents of the University of California | License: [BSD-2-Clause](https://github.com/CAIDA/pybgpstream/blob/master/LICENSE)

AS path extraction and collapsing consecutive ASN repetitions when constructing AS-level topology.

#### PostgreSQL-based Idempotency Keys
- Article: [Implementing Stripe-like Idempotency Keys in Postgres](https://brandur.org/idempotency-keys) — Brandur Leach (Oct 2017)
- Related file: `clean_storage.py`

Persistent idempotency identifiers, atomic processing phases, concurrency control, and inconsistent replay detection—adapted conceptually for versioned transformation and replay-safe persistence.


## Protocol Specifications and Standards

RouteWatch processes observational BGP data from RIPE RIS Live. These specifications define the underlying networking semantics; RouteWatch-specific validation rules, normalization choices, and derived features are not necessarily prescribed by them.

| Specification | Description | Relevance |
|---|---|---|
| [NDJSON Specification](https://github.com/ndjson/ndjson-spec) | Newline-delimited JSON | Stream framing and message reconstruction |
| [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html) | HTTP Semantics | HTTP `Retry-After` handling |
| [RFC 4271](https://www.rfc-editor.org/rfc/rfc4271.html) | Border Gateway Protocol 4 | BGP UPDATE messages, AS paths, and origin attributes |
| [RFC 1997](https://www.rfc-editor.org/rfc/rfc1997.html) | BGP Communities Attribute | Standard BGP communities |
| [RFC 6793](https://www.rfc-editor.org/rfc/rfc6793.html) | BGP Support for Four-Octet AS Numbers | 32-bit ASN representation |
| [RFC 6996](https://www.rfc-editor.org/rfc/rfc6996.html) | Autonomous System Reservation for Private Use | Private ASN detection |
| [RFC 7999](https://www.rfc-editor.org/rfc/rfc7999.html) | BLACKHOLE Community | Blackhole community identification |
| [RFC 9774](https://www.rfc-editor.org/rfc/rfc9774.html) | Deprecation of AS_SET and AS_CONFED_SET | Interpretation of `AS_SET` in observational BGP data |


## Acknowledgements and Third-Party Licensing

Thanks to the maintainers, contributors, and authors behind the libraries, documentation, protocol specifications, and related resources referenced above.

Installed dependencies remain governed by their respective licenses. If any third-party code is incorporated or adapted in future contributions, its original copyright notices and license conditions must be retained.