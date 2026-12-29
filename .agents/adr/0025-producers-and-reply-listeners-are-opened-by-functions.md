# Producers and reply listeners are opened by functions

`open_producer(...)`, `open_producer_from_config(config)`, and `open_reply_listener(...)` are async context managers that yield a `Producer` or a `ReplyListener`. Each object exists only once its client runs, so it has no state from before it opened. The classes hold what callers use while they are open, i.e. `send()`, `expect()`, and `failure`, and callers name them only in annotations. A call after the block exits raises `RuntimeError`, because a caller can still hold the object then.

Before, callers created the object and then entered it with `async with`. Such an object could be used before it opened, or opened twice. So its client, its thread, and its open lifetime were None at first, and it needed a check and an error for each of these cases. Every caller already entered the object where it created it. Invalid arguments now raise when the block is entered, not when the function is called, because the function's body runs only then.

`open_producer()` takes the cluster's bootstrap servers, and `open_producer_from_config()` takes a runtime's `Config`. We rejected one function that takes either, because `options` would mean all of the producer's options in one case and additions to the config's in the other. `Runtime` stays an object that its caller creates and then runs, because health probes need its `status()` before and after the run.

An owner still opens and closes its producer (ADR 0001), and closing still waits up to `close_timeout` (ADR 0016).
