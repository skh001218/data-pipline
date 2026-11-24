"""Kafka 입력의 정규화와 원문 전달 접점을 확인한다."""
import importlib.util

def test_kafka_input_entrypoints_exist():
    """원문 parser만으로 실제 Spark 입력 접점이 구현됐다고 간주하지 않는다."""
    assert importlib.util.find_spec("ingest.stream_input") is not None, "Kafka DataFrame 입력 접점이 없다"
    from ingest.stream_input import build_kafka_stream_source, normalize_kafka_batch
    assert callable(build_kafka_stream_source) and callable(normalize_kafka_batch)


import json

import pytest


class _KafkaBuilderDouble:
    """실 Spark/Kafka 없이 runtime builder에 넘긴 값만 캡처한다."""
    def __init__(self):
        self.formats = []
        self.options_seen = {}
        self.loads = 0
        self.result = object()

    def format(self, name):
        self.formats.append(name)
        return self

    def option(self, name, value):
        assert name not in self.options_seen, "옵션 중복 설정"
        self.options_seen[name] = value
        return self

    def options(self, **values):
        for name, value in values.items():
            self.option(name, value)
        return self

    def load(self):
        self.loads += 1
        return self.result


class _SparkBuilderDouble:
    def __init__(self):
        self.builder = _KafkaBuilderDouble()
        self.reads = 0

    @property
    def readStream(self):
        self.reads += 1
        return self.builder


@pytest.mark.parametrize("port,offset", [(1, 0), (65535, 17)])
def test_input_builder_exact_options_without_network(port, offset):
    """캡처한 0도 그대로 사용하며 정확성 partition 0만 할당한다."""
    from ingest.stream_input import build_kafka_stream_source
    spark = _SparkBuilderDouble()
    host = f"127.0.0.1:{port}"
    topic = "shop.events.replay.fixture-_.9"
    result = build_kafka_stream_source(
        spark, bootstrap_servers=host, run_generation="fixture-_.9", start_offset=offset)
    assert result is spark.builder.result
    assert spark.reads == spark.builder.loads == 1
    assert spark.builder.formats == ["kafka"]
    options = spark.builder.options_seen
    assert set(options) == {"kafka.bootstrap.servers", "assign", "startingOffsets",
                            "failOnDataLoss", "kafka.isolation.level"}
    assert options["kafka.bootstrap.servers"] == host
    assert json.loads(options["assign"]) == {topic: [0]}
    assert json.loads(options["startingOffsets"]) == {topic: {"0": offset}}
    assert str(options["failOnDataLoss"]).lower() == "true"
    assert options["kafka.isolation.level"] == "read_uncommitted"


@pytest.mark.parametrize("changes", [
    {"bootstrap_servers": "example.invalid:9092"},
    {"bootstrap_servers": "localhost:9092"},
    {"bootstrap_servers": "0.0.0.0:9092"},
    {"bootstrap_servers": "127.0.0.1:0"},
    {"bootstrap_servers": "127.0.0.1:65536"},
    {"bootstrap_servers": "127.0.0.1:1,127.0.0.1:2"},
    {"bootstrap_servers": "127.0.0.1:1/path"},
    {"bootstrap_servers": "127.0.0.1:True"},
    {"bootstrap_servers": None},
    {"start_offset": True}, {"start_offset": -1},
    {"start_offset": 1.0}, {"start_offset": "0"}, {"start_offset": None},
    {"run_generation": ""}, {"run_generation": "bad/name"},
    {"run_generation": "한글"}, {"run_generation": "g" * (250 - len("shop.events.replay."))},
    {"run_generation": None},
])
def test_input_builder_rejects_config_before_readstream(changes):
    """설정 오류는 builder 접근 전 거부한다. 서비스·DNS 호출은 없다."""
    from ingest.stream_input import build_kafka_stream_source
    spark = _SparkBuilderDouble()
    args = dict(bootstrap_servers="127.0.0.1:1", run_generation="fixture", start_offset=0)
    args.update(changes)
    with pytest.raises(ValueError):
        build_kafka_stream_source(spark, **args)
    assert spark.reads == spark.builder.loads == 0


def test_input_builder_topic_length_boundary():
    from ingest.stream_input import build_kafka_stream_source
    generation = "g" * (249 - len("shop.events.replay."))
    spark = _SparkBuilderDouble()
    build_kafka_stream_source(spark, bootstrap_servers="127.0.0.1:1",
                              run_generation=generation, start_offset=0)
    assert len(next(iter(json.loads(spark.builder.options_seen["assign"])))) == 249


def _raw_fields():
    """타입 객체 생성은 JVM을 시작하지 않는다."""
    from pyspark.sql.types import (StructField, StringType, IntegerType,
                                  LongType, BinaryType, TimestampType)
    return [StructField(name, kind()) for name, kind in [
        ("topic", StringType), ("partition", IntegerType), ("offset", LongType),
        ("key", BinaryType), ("value", BinaryType), ("timestamp", TimestampType),
        ("timestampType", IntegerType),
    ]]


class _SchemaOnlyBatch:
    def __init__(self, fields, *, streaming=False):
        from pyspark.sql.types import StructType
        self.schema = StructType(fields)
        self.columns = [field.name for field in fields]
        self.isStreaming = streaming

    def __getattr__(self, name):
        raise AssertionError("스키마 거부 전에 Spark 연산에 접근: " + name)


@pytest.mark.parametrize("defect", ["missing", "duplicate", "case", "wrong_type", "streaming"])
def test_input_rejects_schema_without_jvm(defect):
    """틀린 스키마/스트리밍 입력은 UDF 실행·DB 연결 전 거부한다."""
    from ingest.stream_input import normalize_kafka_batch
    from pyspark.sql.types import StructField, StringType
    fields = _raw_fields()
    if defect == "missing":
        fields.pop()
    elif defect == "duplicate":
        fields.append(fields[0])
    elif defect == "case":
        fields.append(StructField("TOPIC", StringType()))
    elif defect == "wrong_type":
        fields[4] = StructField("value", StringType())
    with pytest.raises(ValueError):
        normalize_kafka_batch(_SchemaOnlyBatch(fields, streaming=defect == "streaming"),
                              run_generation="fixture")


# 아래 고정 원문은 production parser로 만들지 않는다. 기대 시간도 정수 리터럴이다.
# 세대만 소유 fixture의 runtime 값으로 바꾼다. raw key는 분류에 쓰지 않는다.
_FIXED_WIRE = (
    b'{"event_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",'
    b'"run_generation":"GENERATION","event_ts":"1970-01-01T00:02:00.000001Z",'
    b'"original_event_ts":"2019-10-01 00:00:00 UTC",'
    b'"sent_at":"1970-01-01T00:03:00.000000Z","replay_batch_id":"fixed",'
    b'"event_type":"purchase","category_id":null,"price":"001.2300"}'
)


def _fixed_raw_records(generation):
    """정상+malformed 3종과 NULL tombstone의 opaque bytes를 고정한다."""
    good = _FIXED_WIRE.replace(b"GENERATION", generation.encode("ascii"))
    return [
        (b"\xff\x00key", good),
        (None, b"\xff\x00not-json"),
        (b"", b'{"run_generation":"' + generation.encode("ascii") + b'"}'),
        (b"\x00", good.replace(b"00:02:00.000001Z", b"bad-time")),
        (None, None),
    ]


def _raw_kafka_df(spark, store, raw_records, *, timestamp_type=1, timestamp_null=False):
    """부모 전용 static fixture. ms는 Spark 정수 함수로 timestamp로 올린다."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                                  LongType, BinaryType)
    schema = StructType([
        StructField("topic", StringType()), StructField("partition", IntegerType()),
        StructField("offset", LongType()), StructField("key", BinaryType()),
        StructField("value", BinaryType()), StructField("broker_ms", LongType()),
        StructField("timestampType", IntegerType()),
    ])
    rows = [(store.topic, 0, offset, key, value,
             None if timestamp_null else 180001, timestamp_type)
            for offset, (key, value) in enumerate(raw_records)]
    return (spark.createDataFrame(rows, schema)
            .withColumn("timestamp", F.timestamp_millis("broker_ms"))
            .drop("broker_ms").coalesce(1))
