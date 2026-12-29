"""How Config builds client options."""

from potik import Config
from potik.core.config import consumer_options, idempotent_producer_options, transactional_producer_options


def test_static_transactional_ids_keep_the_prefix_and_differ_per_group() -> None:
    def transactional_id(group_id: str, instance: str) -> str:
        config = Config(
            bootstrap_servers="broker:9092",
            group_id=group_id,
            transactional_id_prefix="orders",
            consumer_options={"group.instance.id": instance},
        )
        return transactional_producer_options(config, lambda _error, _message: None)["transactional.id"]

    assert transactional_id("a-b", "c") == "orders-3-a-b-c"
    assert transactional_id("a", "b-c") == "orders-1-a-b-c"


def test_producers_partition_keys_as_the_java_client_unless_told_otherwise() -> None:
    def partitioner(config: Config) -> str:
        return transactional_producer_options(config, lambda _error, _message: None)["partitioner"]

    assert partitioner(Config(bootstrap_servers="broker:9092", group_id="g")) == "murmur2_random"
    assert idempotent_producer_options({})["partitioner"] == "murmur2_random"
    for config in (
        Config(bootstrap_servers="broker:9092", group_id="g", producer_options={"partitioner": "consistent_random"}),
        Config(bootstrap_servers="broker:9092", group_id="g", options={"partitioner": "consistent_random"}),
    ):
        assert partitioner(config) == "consistent_random"
    assert idempotent_producer_options({"partitioner": "random"})["partitioner"] == "random"
    config = Config(bootstrap_servers="broker:9092", group_id="g")
    assert "partitioner" not in config.client_config()
    assert "partitioner" not in consumer_options(config)


def test_repr_leaves_out_the_options_which_may_hold_credentials() -> None:
    secret = {"sasl.password": "hunter2"}
    config = Config(
        bootstrap_servers="broker:9092",
        group_id="g",
        options=secret,
        consumer_options=secret,
        producer_options=secret,
    )
    assert "hunter2" not in repr(config)
