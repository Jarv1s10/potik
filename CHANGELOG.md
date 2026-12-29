# Changelog

potik follows [Semantic Versioning](https://semver.org). Before 1.0, a minor version can break the API.

## 0.6.0 (2026-12-29)

- `open_producer()` and `open_reply_listener()` open a `Producer` and a `ReplyListener`, which services no longer create themselves. Replace `async with Producer(...)` with `async with open_producer(...)`, `Producer.from_config(config)` with `open_producer_from_config(config)`, and `ReplyListener(...)` with `open_reply_listener(...)`. The arguments stay the same, except that `correlate` is now `read_correlation_id`. Invalid arguments raise when the `async with` block is entered.
- These public names changed:

| Before | Now |
| --- | --- |
| `max_concurrency` of `build_runtime()`, `Router.handler()`, and `ConcurrencyMiddleware` | `max_concurrent_calls` |
| `key_concurrency` of `Router.handler()` and `Runtime` | `max_concurrent_keys` |
| `potik.OffsetContext` | `potik.PartitionOffsets` |
| `potik.core.BaseMiddleware` | `potik.core.Middleware` |
| `potik.middleware.ExceptionContext` | `potik.middleware.HandlerFailure` |
| `potik.middleware.Rule`, `Match`, and `Decision` | `ExceptionRule`, `ExceptionMatch`, and `RuleDecision` |
| `potik.middleware.DeclaresOutputs` | `potik.middleware.DeclaresOutputTopics` |
| `potik.serde.SerdeContext` | `potik.serde.TopicPart` |
| `potik.serde.Resolver` and `AsyncSerde.resolver()` | `DecoderLoader` and `AsyncSerde.decoder_loader()` |
| `MockCluster.wait_records()` | `MockCluster.wait_for_records()` |
| `RuntimeStatus.running` and `polled_at` | `is_running` and `last_polled_at` |
| `PartitionStatus.paused` and `handler_started_at` | `is_paused` and `oldest_handler_started_at` |

- A middleware's `lifespan` can hold an `anyio` task group open across its `yield`, e.g. for a background task. Before, closing the producer or ending the run raised `RuntimeError: Attempted to exit a cancel scope that isn't the current tasks's current cancel scope`.

## 0.5.0 (2026-12-22)

- An output that the producer cannot take, e.g. one with an `int` key or larger than the producer's `message.max.bytes`, raises `InvalidOutputError` from the handler's call, so exception rules handle it, or its partition stops. It failed the transaction before, and so the whole run, again on every restart. A dead letter that its added headers make too large now stops its partition the same way.
- `Producer.send()` raises `TypeError` or `ValueError` for a record with an invalid field. A header with a lone surrogate, which UTF-8 cannot encode, crashed the process before, from `send()` and from a handler's outputs. A `bytes` header name was sent as the text `b'...'`.
- A cancellation that potik did not request, e.g. from a handler that awaits a cancelled task, stops the partition with `potik.core.UnexpectedCancellationError`, or fails the run if it does not come from a handler call. Before, the partition stopped without a failure, or the run stopped working without ending, and in both cases the health checks passed.
- A failed transaction's error always names the first output that failed. It did not when the broker refused an output, e.g. one above its topic's `max.message.bytes`, before the transaction committed its offsets.
- A caught-up partition commits the end of its log, past the transaction markers and aborted records that follow its last record. Before, the lag of a topic that a transactional producer writes, e.g. another potik service, never reached 0. After retention deleted all of such a topic's records while the app was stopped, its partitions stopped on the next start, although every record was handled. A service with such input now commits transactions without outputs at times, which `commit` middleware also sees.
- A run whose event loop closes while it runs, e.g. because `asyncio.run()`'s main function returned, ends. The process hung before.
- A partition added to a topic during a run no longer fails the run with `_UNKNOWN_PARTITION`.
- `Config.shutdown_grace_ms` defaults to 10 seconds, so on a shutdown, handlers have that long to finish before the runtime cancels them. It was 0, which cancelled them at once, and their records ran again on the next start. To keep that, e.g. in tests that cancel a run while a handler waits, set it to 0.
- `repr()` of a `Config` leaves out its options. It showed credentials such as `sasl.password` before.
- A transaction no longer waits for the poll in progress to read the consumer's group metadata, which took about 13 ms of each transaction with little traffic.

## 0.4.0 (2026-11-24)

- The runtime's transactional producer and `Producer` default to the `murmur2_random` partitioner, which puts a key in the same partition as the Java client and the clients that follow it, e.g. Kafka Streams and aiokafka. They used librdkafka's default, `consistent_random`, before, which hashes keys with CRC32, so a key that another client also wrote went to a different partition. Keyed records now go to different partitions than before. To keep the old partitions, set `partitioner` to `consistent_random` in `producer_options` and in a `Producer`'s `options`.

## 0.3.2 (2026-11-22)

- potik supports Python 3.15. It requires confluent-kafka 2.16.2 or later, the first release with Python 3.15 wheels.

## 0.3.1 (2026-11-14)

- `potik.testing.handle_record()` raises `InvalidOutputError` when a middleware returns something other than a list or tuple of `ProducerRecord`s, as a run does. It returned the invalid result before, e.g. a single `ProducerRecord`'s fields as a list.
- An exception rule that raises passes the exception to the next rule, and `ExceptionMiddleware` logs the rule's exception. The rule's exception propagated before, so later rules, e.g. a catch-all `dead_letter()`, never ran, and the partition stopped with the rule's exception in place of the handler's.

## 0.3.0 (2026-11-07)

- Reading a newly assigned partition's committed offset retries until `rebalance_timeout_ms` when the coordinator's connection times out, e.g. when a broker stalls for 10 seconds or more, or when the coordinator moves to another broker. The run failed with `Failed to get committed offsets: Local: Timed out` or `NOT_COORDINATOR` before.
- `potik.testing.handle_record()` runs one record through a runtime's middleware, exception rules, and handler, without Kafka, and returns its outputs, so a test can check decoding, dependencies, rules, and outputs without a `MockCluster`.
- `ProducerRecord` takes a `timestamp`, in milliseconds since the Unix epoch, and so does calling a `Topic`, e.g. to keep an input's event time on its outputs. The default, None, is still the time the producer sends the record. It is the record's last field, so code that unpacks a `ProducerRecord` into its fields needs one more name.
- `dead_letter_headers` adds `potik.dlq.source.timestamp`, the failed record's timestamp. The dead letter's own timestamp stays the time it is written.
- A dead letter of a record that already holds `potik.dlq.*` headers, e.g. one that a retry topic sent back, replaces them, and any received header with the name of a header that the `headers` function adds. It kept both before, so a reader that takes a header's first value saw the oldest failure.
- `TracingMiddleware` and `MetricsMiddleware` set `error.type`, and a span's status description, from the single exception of an `ExceptionGroup` that holds only one, e.g. from a task group in which one task failed, as exception rules see it. They named `builtins.ExceptionGroup` before. A span still records the group as raised.
- An exception from `TracingMiddleware`'s `key_text` leaves the key out of the span, and the middleware logs the first one, instead of failing the record, its outputs, or the `Producer.send()`. The record's failure bypassed the exception rules, so it stopped the partition.

## 0.2.1 (2026-11-06)

- `TracingMiddleware` adds a `cancelled` event to an existing transaction span when its call is cancelled, as it does for handling and sending. Cancellation still does not force a transaction to be sampled.
- `retry()` and `retry_forever()` keep a supplied backoff even when its callable object is falsy, instead of replacing it with the default.
- `ExponentialBackoff` rejects NaN in `initial_seconds`, `max_seconds`, and `multiplier` at construction, instead of failing during a retry or silently ignoring a NaN cap.
- `TracingMiddleware` no longer unpacks a single `ProducerRecord` that a middleware returns in place of a list, so the runtime reports the mistake as such instead of as a `str` in the list.
- A topic of `float` values or keys takes an `int` too, and one of `complex` an `int` or a `float`, as type checkers do, instead of failing with `EncodeError`.
- A handler's value and `Key()` parameters read the record that middleware passes to `call_next`, through its own `value()` and `key()`, e.g. a subclass with a decrypted value. They read `confluent_kafka.Message`'s methods before, which ignored the subclass and failed for other record types.
- `potik.partition.stopped` reports every run of a meter provider, also when some `MetricsMiddleware` instances use it as the global provider and others are given it explicitly. The runs of the instances that named it the other way than the first one went unreported.
- A `Depends(functools.partial(fn))` of a function decorated with `@contextmanager` or `@asynccontextmanager` fails registration, as `Depends(fn)` does. The handler got the unentered context manager before, and its teardown never ran.
- `RetryAfter` rejects a NaN delay with `ValueError`, which stops the partition with the handler's failure as its context. A NaN delay, e.g. from a malformed `Retry-After` value, waited forever before.
- `copy.copy()` and `copy.deepcopy()` of a `Topic`, or of an object that holds one, e.g. settings, return the same topic, as for any immutable object. They raised `AttributeError` before.

## 0.2.0 (2026-10-30)

- `Depends()` gives handlers dependencies in the style of FastAPI: sync and async functions, and functions that yield, whose code after `yield` runs after each handler call and sees its exception. A dependency's parameters take parts of the record, the run's context, and other dependencies, and registration checks them against the topic. A call decodes each part of the record once for all the parameters that take it, and a dependency can limit how long a call runs with `anyio.fail_after()` or `anyio.move_on_after()` around `yield`.
- A transaction that fails with an error that requires an abort, e.g. the sequence gap that an aborted attempt leaves after a rebalance, is aborted and repeated, up to three attempts, instead of failing the run.
- Committing and aborting a transaction wait at most `transaction_timeout_ms`, so a broker outage longer than a transaction fails the run instead of hanging it. librdkafka 2.16.0 can still hold a transaction's offset commit until a broker returns ([confluentinc/librdkafka#5456](https://github.com/confluentinc/librdkafka/issues/5456)), and the liveness probe then restarts the process.
- Reading a partition's log bounds when it is assigned, and a reply listener's end offsets on entry, retry a request that loses its broker connection, e.g. right after startup.

## 0.1.0 (2026-10-29)

The first release.

- Async handlers whose outputs commit with the input's offset in one Kafka transaction, so `read_committed` consumers see each output exactly once.
- Concurrent partitions, with records in order within each partition, and handlers that may run for as long as they need.
- Opt-in key concurrency, which runs a topic's records with different keys concurrently and keeps each key's records in order, with exactly-once outputs.
- Typed topics with pydantic, msgspec, and text serdes, and async serdes for formats that need I/O to decode.
- Exception rules that retry handlers, skip records, or write dead letters. A failure without a rule stops only its partition.
- Concurrency limits, a startup check for missing topics, and OpenTelemetry tracing and metrics as middleware.
- Shutdown on SIGTERM, and liveness and readiness checks for Kubernetes probes.
- A `Producer` that sends outside transactions, and a `MockCluster` for tests.
- A `ReplyListener` that awaits replies to requests in the API replica that sent them.
- `potik.core`, the runtime without the typed layer.
