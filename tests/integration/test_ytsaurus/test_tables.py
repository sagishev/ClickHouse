import json

import pytest
from helpers.cluster import ClickHouseCluster, is_arm

from .yt_helpers import YtsaurusURIHelper, YTsaurusCLI

# The `ytsaurus_backend` docker image is amd64-only.
if is_arm():
    pytestmark = pytest.mark.skip


cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "instance",
    main_configs=["configs/display_secrets.xml", "configs/ytsaurus_cluster.xml"],
    user_configs=["configs/allow_experimental_ytsaurus.xml"],
    with_ytsaurus=True,
    stay_alive=True,
)

yt_uri_helper = YtsaurusURIHelper(cluster.ytsaurus_port)


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster

    finally:
        cluster.shutdown()


def test_yt_simple_table_engine(started_cluster):
    table = "//tmp/table"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(table, '{"a":"10","b":"20"}\n{"a":"20","b":"40"}')
    instance.rotate_logs()
    instance.query(
        f"CREATE TABLE yt_test(a Int32, b Int32) ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table}', '{yt_uri_helper.token}')"
    )

    assert instance.query("SELECT * FROM yt_test") == "10\t20\n20\t40\n"
    assert instance.query("SELECT a,b FROM yt_test") == "10\t20\n20\t40\n"
    assert instance.query("SELECT a FROM yt_test") == "10\n20\n"

    assert instance.query("SELECT * FROM yt_test WHERE a > 15") == "20\t40\n"
    instance.wait_for_log_line("Get list of heavy proxies from path")

    instance.query("DROP TABLE yt_test SYNC")

    yt.remove_table(table)


def test_yt_simple_table_function(started_cluster):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table("//tmp/table", '{"a":"10","b":"20"}\n{"a":"20","b":"40"}')

    assert (
        instance.query(
            f"SELECT * FROM ytsaurus('{yt_uri_helper.uri}','//tmp/table', '{yt_uri_helper.token}','a Int32, b Int32')"
        )
        == "10\t20\n20\t40\n"
    )
    assert (
        instance.query(
            f"SELECT a,b FROM ytsaurus('{yt_uri_helper.uri}','//tmp/table', '{yt_uri_helper.token}', 'a Int32, b Int32')"
        )
        == "10\t20\n20\t40\n"
    )
    assert (
        instance.query(
            f"SELECT a FROM ytsaurus('{yt_uri_helper.uri}','//tmp/table', '{yt_uri_helper.token}','a Int32, b Int32')"
        )
        == "10\n20\n"
    )
    assert (
        instance.query(
            f"SELECT * FROM ytsaurus('{yt_uri_helper.uri}','//tmp/table', '{yt_uri_helper.token}','a Int32, b Int32') WHERE a > 15"
        )
        == "20\t40\n"
    )
    yt.remove_table("//tmp/table")


@pytest.mark.parametrize(
    "yt_data_type, yt_data, ch_column_type, ch_data_expected, expect_throw",
    [
        pytest.param("uint8", "1", "UInt8", "1", False, id="uint8"),
        pytest.param("uint16", "1", "UInt16", "1", False, id="uint16"),
        pytest.param(
            "uint32", "1000000000", "UInt32", "1000000000", False, id="uint32"
        ),
        pytest.param(
            "uint64", "1000000000000", "UInt64", "1000000000000", False, id="uint64"
        ),
        pytest.param("int8", "-1", "Int8", "-1", False, id="int8"),
        pytest.param("int16", "-1000", "Int16", "-1000", False, id="int16"),
        pytest.param("int32", "-1000000000", "Int32", "-1000000000", False, id="int32"),
        pytest.param(
            "int64", "-1000000000000", "Int64", "-1000000000000", False, id="int64"
        ),
        pytest.param("string", '"text"', "String", "text", False, id="string"),
        pytest.param("utf8", '"text"', "String", "text", False, id="utf8"),
        pytest.param("float", "0.1", "Float32", "0.1", False, id="float"),
        pytest.param("double", "0.1", "Float64", "0.1", False, id="doubles"),
        pytest.param("boolean", "true", "Bool", "true", False, id="boolean"),
        pytest.param(
            "uuid",
            '"ba122011-349f-423b-873b-9d6a79c688ab"',
            "UUID",
            "ba122011-349f-423b-873b-9d6a79c688ab",
            False,
            id="uuid",
        ),
        pytest.param("date", "42", "Date", "1970-02-12", False, id="date"),
        pytest.param(
            "datetime",
            "42",
            "DateTime64(0)",
            "1970-01-01 00:00:42",
            False,
            id="datetime",
        ),
        pytest.param(
            "timestamp",
            "42",
            "DateTime64(6)",
            "1970-01-01 00:00:00.000042",
            False,
            id="timestamp",
        ),
        pytest.param("interval", "42", "Int64", "42", False, id="interval"),
        pytest.param("date32", "42", "Date", "1970-02-12", False, id="date32"),
        pytest.param(
            "datetime64",
            "42",
            "DateTime64(0)",
            "1970-01-01 00:00:42",
            False,
            id="datetime",
        ),
        pytest.param(
            "timestamp64",
            "42",
            "DateTime64(6)",
            "1970-01-01 00:00:00.000042",
            False,
            id="timestamp",
        ),
        pytest.param("interval64", "42", "Int64", "42", False, id="interval"),
    ],
)
def test_ytsaurus_primitive_types(
    started_cluster,
    yt_data_type,
    yt_data,
    ch_column_type,
    ch_data_expected,
    expect_throw,
):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    table_path = "//tmp/table"
    column_name = "a"
    yt_data_json = f'{{"{column_name}":{yt_data}}}\n'

    yt.create_table(table_path, yt_data_json, schema={column_name: yt_data_type})
    instance.query(
        f"CREATE TABLE yt_test(a {ch_column_type}) ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}')"
    )
    try:
        yt_result = instance.query("SELECT a FROM yt_test")
        assert yt_result == f"{ch_data_expected}\n"
        assert not expect_throw
    except:
        assert expect_throw
    finally:
        instance.query("DROP TABLE yt_test")
        yt.remove_table(table_path)


@pytest.mark.parametrize(
    "yt_data_type, yt_data, ch_column_type, ch_data_expected, expect_throw",
    [
        pytest.param(
            "[{name = a; type_v3 = {type_name=optional; item=string;};};]",
            '"ABBA"',
            "Nullable(String)",
            "ABBA",
            False,
            id="optional",
        ),
        pytest.param(
            "[{name = a; type_v3 = {type_name=optional; item=string;};};]",
            "null",
            "Nullable(String)",
            "\\N",
            False,
            id="optional_null",
        ),
        pytest.param(
            "[{name = a; type_v3 = {type_name=list; item=int8;};};]",
            "[1, 2]",
            "Array(Int8)",
            "[1,2]",
            False,
            id="list",
        ),
        pytest.param(
            "[{name = a; type_v3 = {type_name = struct; members = [{name=first;type=int8};{name=second;type=int16};];};};]",
            '{"first": -1, "second": 300}',
            "Tuple(first Int8, second Int16)",
            "(-1,300)",
            False,
            id="struct",
        ),
        pytest.param(
            "[{name = a; type_v3 = {type_name=tuple; elements=[{type=double;};{type=float;};];};};]",
            "[0.1,1.0]",
            "Tuple(Float64, Float32)",
            "(0.1,1)",
            False,
            id="tuple",
        ),
        pytest.param(
            "[{name = a; type_v3 = {type_name=dict; key=int64; value={type_name=optional;item=string;};};};]",
            '[[42, "good"], [1, "bad"]]',
            "Map(Int64, Nullable(String))",
            "{42:'good',1:'bad'}",
            False,
            id="dict",
        ),
        pytest.param(
            "[{name = a; type_v3 = {type_name=variant; elements=[{type=int32;};{type=string;};];};};]",
            "[0, 42]",
            "Variant(Int32, String)",
            "[0,42]",
            False,
            id="variant",
        ),
        pytest.param(
            "[{name = a; type_v3 = {type_name=variant; elements=[{type=int32;};{type=string;};];};};]",
            '[1, "value"]',
            "Variant(Int32, String)",
            '[1,"value"]',
            False,
            id="variant",
        ),
        pytest.param(
            '[{name = a; type_v3 = {type_name=tagged; tag="image\\svg"; item=double;};};]',
            "0.1",
            "Float64",
            "0.1",
            False,
            id="tagged",
        ),
        pytest.param(
            "[{name = a; type = any;};]",
            "[1, 2]",
            "Array(Int32)",
            "[1,2]",
            False,
            id="Array_simple",
        ),
        pytest.param(
            "[{name = a; type = any;};]",
            "[[1,1],[1,1]]",
            "Array(Array(Int32))",
            "[[1,1],[1,1]]",
            False,
            id="Array_complex",
        ),
        pytest.param(
            "[{name = a; type = any;};]",
            '{"a":"hello", "38 parrots":[38]}',
            "String",
            '{"a":"hello","38 parrots":[38]}',
            False,
            id="dict_any",
        ),
    ],
)
def test_ytsaurus_composite_types(
    started_cluster,
    yt_data_type,
    yt_data,
    ch_column_type,
    ch_data_expected,
    expect_throw,
):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    table_path = "//tmp/table"
    column_name = "a"
    yt_data_json = f'{{"{column_name}":{yt_data}}}\n'
    create_command = (
        f"yt create table {table_path} --attributes "
        + " '{schema = "
        + yt_data_type
        + "}'"
    )
    print(create_command)
    yt.exec(create_command)
    if len(yt_data) > 0:
        yt.write_table(table_path, yt_data_json, False)
    instance.query(
        f"CREATE TABLE yt_test(a {ch_column_type}) ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}')"
    )
    yt.write_table(table_path, yt_data_json, False)
    try:
        assert instance.query("SELECT a FROM yt_test") == f"{ch_data_expected}\n"
    except:
        assert expect_throw
    finally:
        instance.query("DETACH TABLE yt_test")
        instance.query("ATTACH TABLE yt_test")

        instance.query("DROP TABLE yt_test")
        yt.remove_table(table_path)


def test_disable_schema_check(started_cluster):
    table_path = "//tmp/table"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(table_path, '{"a":1,"b":2}\n{"a":2,"b":4}')
    instance.query(
        f"CREATE TABLE t0(a String, b String) ENGINE=YTsaurus('{yt_uri_helper.uri}', '//tmp/table', '{yt_uri_helper.token}') SETTINGS check_table_schema = 0"
    )
    instance.query("SELECT * FROM t0")
    instance.query("DROP TABLE t0")
    yt.remove_table(table_path)


def test_ytsaurus_multiple_tables(started_cluster):
    table_path = "//tmp/table"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(table_path, '{"a":"10","b":"20"}\n{"a":"20","b":"40"}')

    instance.query("CREATE DATABASE db")
    instance.query(
        f"CREATE TABLE db.good(a Int32, b Int32) ENGINE=YTsaurus('{yt_uri_helper.uri}', '//tmp/table', '{yt_uri_helper.token}')"
    )
    instance.query(
        f"CREATE TABLE db.bad(a Int32, b Int32) ENGINE=YTsaurus('{yt_uri_helper.uri}', '//tmp/table', 'IncorrectToken')"
    )

    instance.query("SELECT * FROM db.good")
    instance.query_and_get_error("SELECT * FROM db.bad")

    instance.query(
        f"CREATE TABLE db.good2(a Int32, b Int32) ENGINE=YTsaurus('{yt_uri_helper.uri}', '//tmp/table', '{yt_uri_helper.token}')"
    )
    instance.query("Select * from db.good2")

    instance.query(
        f"CREATE TABLE db.bad2(a Int32, b Int32) ENGINE=YTsaurus('{yt_uri_helper.uri}', '//tmp/table', 'IncorrectToken')"
    )
    instance.query_and_get_error("select * from db.bad2")
    instance.query("select * from db.good2")
    instance.query("select * from db.good")
    instance.query_and_get_error("select * from db.bad")

    instance.query("DROP DATABASE db")
    yt.remove_table(table_path)


def test_ytsaurus_dynamic_table(started_cluster):
    table_path = "//tmp/dynamic_table"
    instance.rotate_logs()
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(
        table_path,
        '{"a":10,"b":"20"}{"a":20,"b":"40"}',
        dynamic=True,
        schema={"a": "int32", "b": "string"},
        retry_count=5,
    )

    instance.query(
        f"CREATE TABLE yt_test(a Int32, b Int32) ENGINE=YTsaurus('{yt_uri_helper.uri}', '//tmp/dynamic_table', '{yt_uri_helper.token}') SETTINGS check_table_schema = 0"
    )
    assert instance.query("SELECT * FROM yt_test") == "10\t20\n20\t40\n"
    instance.wait_for_log_line("Get list of heavy proxies from path")
    instance.query("DROP TABLE yt_test SYNC")
    yt.remove_table("//tmp/dynamic_table")


def test_hiding_credentials(started_cluster):
    table_name = "yt_hide_cred"
    instance.query(
        f"CREATE TABLE {table_name}(a Int32, b Int32) ENGINE=YTsaurus('{yt_uri_helper.uri}', '//tmp/{table_name}', '{yt_uri_helper.token}')"
    )

    instance.query("SYSTEM FLUSH LOGS")
    message = instance.query(
        f"SELECT message FROM system.text_log WHERE message ILIKE '%CREATE TABLE {table_name}%'"
    )
    assert (
        f"YTsaurus(\\'{yt_uri_helper.uri}\\', \\'//tmp/{table_name}\\', \\'[HIDDEN]\\'"
        in message
    )

    engine_full_hidden = instance.query(
        f"SELECT engine_full FROM system.tables WHERE name='{table_name}';"
    )
    assert "[HIDDEN]" in engine_full_hidden

    engine_full = instance.query(
        f"SELECT engine_full FROM system.tables WHERE name='{table_name}' SETTINGS format_display_secrets_in_show_and_select=1;"
    )
    assert f"{yt_uri_helper.token}" in engine_full

    instance.query(f"DROP TABLE {table_name};")


def test_yt_multiple_endpoints(started_cluster):
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table("//tmp/table", '{"a":"10","b":"20"}\n{"a":"20","b":"40"}')

    instance.query(
        f"CREATE TABLE yt_test(a Int32, b Int32) ENGINE=YTsaurus('http://incorrect_enpoint|{yt_uri_helper.uri}', '//tmp/table', '{yt_uri_helper.token}') SETTINGS http_max_tries = 10, http_retry_max_backoff_ms=2000"
    )

    assert (
        instance.query(
            "SELECT * FROM yt_test SETTINGS http_max_tries = 10, http_retry_max_backoff_ms=2000"
        )
        == "10\t20\n20\t40\n"
    )
    assert (
        instance.query(
            "SELECT a,b FROM yt_test SETTINGS http_max_tries = 10, http_retry_max_backoff_ms=2000"
        )
        == "10\t20\n20\t40\n"
    )
    assert (
        instance.query(
            "SELECT a FROM yt_test SETTINGS http_max_tries = 10, http_retry_max_backoff_ms=2000"
        )
        == "10\n20\n"
    )

    assert (
        instance.query(
            "SELECT * FROM yt_test WHERE a > 15 SETTINGS http_max_tries = 10, http_retry_max_backoff_ms=2000"
        )
        == "20\t40\n"
    )

    instance.query("DROP TABLE yt_test SYNC")

    yt.remove_table("//tmp/table")


def test_ytsaurus_cyrillic_strings(started_cluster):
    table_path = "//tmp/table"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(
        table_path,
        '{"a":10,"b":"привет"}{"a":20,"b":"пока"}',
        schema={"a": "int32", "b": "string"},
    )

    instance.query(
        f"CREATE TABLE yt_test(a Int32, b String) ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}')"
    )
    assert instance.query("SELECT * FROM yt_test") == "10\tпривет\n20\tпока\n"
    instance.query("DROP TABLE yt_test SYNC")
    yt.remove_table(table_path)


def test_ytsaurus_select_subset_of_columns(started_cluster):
    table_path = "//tmp/table"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(
        table_path,
        '{"a":10,"b":20, "c": 1}{"a":20,"b":40, "c": 2}',
        schema={"a": "int32", "b": "int32", "c": "int32"},
    )

    instance.query(
        f"CREATE TABLE yt_test(a Int32, b Int32) ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}') SETTINGS check_table_schema = 0"
    )
    assert instance.query("SELECT * FROM yt_test") == "10\t20\n20\t40\n"

    assert (
        instance.query(
            f"SELECT a,b FROM ytsaurus('{yt_uri_helper.uri}','{table_path}', '{yt_uri_helper.token}', 'a Int32, b Int32')"
        )
        == "10\t20\n20\t40\n"
    )
    instance.query("DROP TABLE yt_test SYNC")
    yt.remove_table(f"{table_path}")


def test_ytsaurus_replicated_table(started_cluster):
    table_path = "//tmp/replicated_table"
    yt = YTsaurusCLI(
        started_cluster,
        instance,
        yt_uri_helper.host,
        yt_uri_helper.port,
        yt_uri_helper.ytcluster_name,
    )

    yt.create_replciated_table(
        table_path,
        yt_uri_helper.ytcluster_name,
        '{"a":10,"b":20, "c": 1}{"a":20,"b":40, "c": 2}',
        schema={"a": "int32", "b": "int32", "c": "int32"},
    )
    instance.query(
        f"CREATE TABLE yt_test(a Int32, b Int32) ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}') SETTINGS check_table_schema = 0"
    )
    assert instance.query("SELECT * FROM yt_test") == "10\t20\n20\t40\n"
    instance.query("DROP TABLE yt_test SYNC")
    yt.remove_replicated_table(f"{table_path}")


def test_yt_named_collection(started_cluster):
    table = "//tmp/table"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(table, '{"a":"10","b":"20"}\n{"a":"20","b":"40"}')
    instance.rotate_logs()
    instance.query(
        f"""
            CREATE NAMED COLLECTION ytsaurus_nc AS
            http_proxy_urls = '{yt_uri_helper.uri}',
            cypress_path = '{table}',
            oauth_token = '{yt_uri_helper.token}'
            """
    )

    instance.query(
        "CREATE TABLE yt_test(a Int32, b Int32) ENGINE=YTsaurus(ytsaurus_nc)"
    )

    assert instance.query("SELECT * FROM yt_test") == "10\t20\n20\t40\n"
    assert instance.query("SELECT a,b FROM yt_test") == "10\t20\n20\t40\n"
    assert instance.query("SELECT a FROM yt_test") == "10\n20\n"

    assert instance.query("SELECT * FROM yt_test WHERE a > 15") == "20\t40\n"
    instance.wait_for_log_line("Get list of heavy proxies from path")

    assert (
        instance.query("SELECT * FROM ytsaurus(ytsaurus_nc, 'a Int32, b Int32')")
        == "10\t20\n20\t40\n"
    )

    instance.query("DROP TABLE yt_test SYNC")
    instance.query("DROP NAMED COLLECTION ytsaurus_nc")

    yt.remove_table(table)


def test_yt_parallelization(started_cluster):
    table = "//tmp/table"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    N = 111
    data = "".join([f'{{"a" : {i} }}' for i in range(0, N)])

    yt.create_table(table, data)
    instance.query(
        f"""
        CREATE TABLE t0(a Int32)
        ENGINE=YTsaurus('{yt_uri_helper.uri}', '//tmp/table', '{yt_uri_helper.token}')
        SETTINGS max_streams = 4, min_rows_for_spawn_stream = 25
        """
    )
    expected_sum = (0 + (N - 1)) * N // 2
    assert int(instance.query("SELECT sum(a) FROM t0")) == expected_sum
    instance.query("DROP TABLE t0 SYNC")
    yt.remove_table(table)


def get_last_read_table_query():
    instance.query("SYSTEM FLUSH LOGS")
    query = instance.query(
        """
        SELECT decodeURLComponent(message)
        FROM system.text_log
        WHERE logger_name = 'YTsaurusClient'
          AND message LIKE '%query type read_table%'
        ORDER BY event_time_microseconds DESC
        LIMIT 1
        """
    )
    assert "read_table" in query
    return query


def test_ytsaurus_static_table_column_projection(started_cluster):
    table_path = "//tmp/static_projection"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(
        table_path,
        '{"a":1,"b":"first","c":"skip-c"}\n{"a":2,"b":"second","c":"skip-c"}',
        dynamic=False,
        schema={"a": "int32", "b": "string", "c": "string"},
        sorted_columns={"a"},
    )

    instance.query(
        f"CREATE TABLE yt_static_projection(a Int32, b String, c String) "
        f"ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}')"
    )
    instance.rotate_logs()

    assert instance.query("SELECT b FROM yt_static_projection") == "first\nsecond\n"

    read_table_query = get_last_read_table_query()
    assert 'columns=["b"]' in read_table_query

    instance.query("DROP TABLE yt_static_projection SYNC")
    yt.remove_table(table_path)


def test_ytsaurus_static_table_primary_key_range_pushdown(started_cluster):
    table_path = "//tmp/static_pk_range"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    data = "\n".join(f'{{"a":{i},"b":"value-{i}"}}' for i in range(100))
    yt.create_table(
        table_path,
        data,
        dynamic=False,
        schema={"a": "int32", "b": "string"},
        sorted_columns={"a"},
    )

    instance.query(
        f"CREATE TABLE yt_static_range(a Int32, b String) "
        f"ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}')"
    )
    instance.rotate_logs()

    assert instance.query(
        "SELECT b FROM yt_static_range WHERE a >= 40 AND a < 45 ORDER BY a"
    ) == "".join(f"value-{i}\n" for i in range(40, 45))

    read_table_query = get_last_read_table_query()
    assert 'key_bound=[">=";[40]]' in read_table_query

    # Several streams split the key range by rows; the last one reads to the end of the table.
    split = (
        f"ytsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}', 'a Int32, b String', "
        "SETTINGS min_rows_for_spawn_stream = 10, max_streams = 4)"
    )
    assert instance.query(f"SELECT count(), sum(a) FROM {split} WHERE a >= 20 AND a < 90") == f"70\t{sum(range(20, 90))}\n"
    instance.wait_for_log_line("Will read static table //tmp/static_pk_range with [2-4] streams split by key")
    assert instance.query(f"SELECT count(), sum(a) FROM {split} WHERE a >= 20") == f"80\t{sum(range(20, 100))}\n"
    instance.wait_for_log_line("Will read static table //tmp/static_pk_range with [2-4] streams split by rows")
    assert instance.query(f"SELECT count(), sum(a) FROM {split} WHERE a > -5 AND a < 3") == f"3\t{sum(range(0, 3))}\n"
    assert instance.query(f"SELECT count(), sum(a) FROM {split}") == f"100\t{sum(range(100))}\n"
    assert instance.query(f"SELECT b FROM {split} WHERE a = 77") == "value-77\n"

    instance.query("DROP TABLE yt_static_range SYNC")
    yt.remove_table(table_path)


def test_ytsaurus_static_table_virtual_columns(started_cluster):
    table_path = "//tmp/static_virtuals"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(
        table_path,
        '{"a":1}\n{"a":2}',
        dynamic=False,
        schema={"a": "int32"},
        sorted_columns={"a"},
    )

    instance.query(
        f"CREATE TABLE yt_virtuals(a Int32) "
        f"ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}')"
    )

    assert (
        instance.query("SELECT _database, _table, a FROM yt_virtuals ORDER BY a")
        == "default\tyt_virtuals\t1\ndefault\tyt_virtuals\t2\n"
    )

    instance.query("DROP TABLE yt_virtuals SYNC")
    yt.remove_table(table_path)


def test_ytsaurus_static_table_string_primary_key_range_pushdown(started_cluster):
    table_path = "//tmp/static_pk_range_string"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(
        table_path,
        '{"k":"apple","v":1}\n{"k":"banana","v":2}\n{"k":"cherry","v":3}',
        dynamic=False,
        schema={"k": "string", "v": "int32"},
        sorted_columns={"k"},
    )

    instance.query(
        f"CREATE TABLE yt_static_range_string(k String, v Int32) "
        f"ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}')"
    )
    instance.rotate_logs()

    assert (
        instance.query("SELECT v FROM yt_static_range_string WHERE k = 'banana'") == "2\n"
    )

    read_table_query = get_last_read_table_query()
    assert 'key_bound=[">=";["banana"]]' in read_table_query

    instance.query("DROP TABLE yt_static_range_string SYNC")
    yt.remove_table(table_path)


def test_ytsaurus_static_table_composite_primary_key_range_pushdown(started_cluster):
    table_path = "//tmp/static_pk_range_composite"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    rows = [
        {"k_int": k_int, "k_str": k_str, "k_bool": k_bool, "v": index}
        for index, (k_int, k_str, k_bool) in enumerate(
            (k_int, k_str, k_bool)
            for k_int in (1, 2, 3)
            for k_str in ("a", "b")
            for k_bool in (False, True)
        )
    ]
    yt.create_table(
        table_path,
        "\n".join(json.dumps(row) for row in rows),
        dynamic=False,
        schema={"k_int": "int64", "k_str": "string", "k_bool": "boolean", "v": "int32"},
        sorted_columns={"k_int", "k_str", "k_bool"},
    )

    instance.query(
        f"CREATE TABLE yt_static_range_composite(k_int Int64, k_str String, k_bool Bool, v Int32) "
        f"ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}')"
    )
    instance.rotate_logs()

    assert (
        instance.query(
            "SELECT v FROM yt_static_range_composite WHERE k_int = 2 AND k_str = 'b' AND NOT k_bool"
        )
        == "6\n"
    )
    read_table_query = get_last_read_table_query()
    assert 'key_bound=[">=";[2;"b";%false]]' in read_table_query
    assert 'key_bound=["<=";[2;"b";%false]]' in read_table_query

    assert (
        instance.query(
            "SELECT v FROM yt_static_range_composite WHERE k_int = 2 AND k_str > 'a' ORDER BY v"
        )
        == "6\n7\n"
    )
    read_table_query = get_last_read_table_query()
    assert 'key_bound=[">";[2;"a"]]' in read_table_query
    assert 'key_bound=["<=";[2]]' in read_table_query

    instance.query("DROP TABLE yt_static_range_composite SYNC")
    yt.remove_table(table_path)


def test_ytsaurus_static_table_arrow_encoding(started_cluster):
    table_path = "//tmp/static_arrow"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    data = "\n".join(f'{{"a":{i},"b":"value-{i}"}}' for i in range(100))
    yt.create_table(
        table_path,
        data,
        dynamic=False,
        schema={"a": "int32", "b": "string"},
        sorted_columns={"a"},
    )

    instance.query(
        f"CREATE TABLE yt_static_arrow(a Int32, b String) "
        f"ENGINE=YTsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}') "
        f"SETTINGS read_table_arrow_encoding = 1"
    )
    instance.rotate_logs()

    assert instance.query("SELECT sum(a) FROM yt_static_arrow") == f"{sum(range(100))}\n"
    assert instance.query("SELECT b FROM yt_static_arrow WHERE a = 42") == "value-42\n"

    instance.query("SYSTEM FLUSH LOGS")
    assert "arrow encoding" in instance.query(
        """
        SELECT message
        FROM system.text_log
        WHERE logger_name = 'YTsaurusSourceFactory'
          AND message LIKE '%arrow encoding%'
        ORDER BY event_time_microseconds DESC
        LIMIT 1
        """
    )

    instance.query("DROP TABLE yt_static_arrow SYNC")
    yt.remove_table(table_path)


def test_ytsaurus_cluster_table_function(started_cluster):
    table_path = "//tmp/cluster_static"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    N = 1000
    yt.create_table(
        table_path,
        "\n".join(f'{{"a":{i},"b":"value-{i}"}}' for i in range(N)),
        dynamic=False,
        schema={"a": "int32", "b": "string"},
    )
    instance.rotate_logs()

    plain = f"ytsaurus('{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}', 'a Int32, b String')"
    # Tiny tasks, so that the table is split into many of them and both connections of the cluster read some.
    clustered = (
        f"ytsaurusCluster('yt_test', '{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}', 'a Int32, b String', "
        "SETTINGS cluster_data_weight_per_partition = 1000, max_streams = 2)"
    )
    query = "SELECT count(), sum(a), sum(length(b)) FROM {}"
    assert instance.query(query.format(clustered)) == instance.query(query.format(plain))
    assert instance.query(query.format(clustered)) == f"{N}\t{N * (N - 1) // 2}\t{sum(len(f'value-{i}') for i in range(N))}\n"
    assert instance.query(f"SELECT b FROM {clustered} WHERE a = 777") == "value-777\n"

    instance.wait_for_log_line("Will read static table //tmp/cluster_static on the cluster in")
    yt.remove_table(table_path)


def test_ytsaurus_cluster_key_range_pushdown(started_cluster):
    table_path = "//tmp/cluster_sorted"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(
        table_path,
        "\n".join(f'{{"a":{i},"b":"value-{i}"}}' for i in range(100)),
        dynamic=False,
        schema={"a": "int32", "b": "string"},
        sorted_columns={"a"},
    )
    instance.rotate_logs()

    def clustered(extra_settings=""):
        return (
            f"ytsaurusCluster('yt_test', '{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}', 'a Int32, b String', "
            f"SETTINGS cluster_data_weight_per_partition = 100{extra_settings})"
        )

    expected = "".join(f"value-{i}\n" for i in range(40, 45))
    query = "SELECT b FROM {} WHERE a >= 40 AND a < 45 ORDER BY a"

    # By default a key range bounded on both sides is split by the key into several tasks, with no transaction and no
    # `partition_tables`.
    assert instance.query(query.format(clustered())) == expected
    instance.wait_for_log_line("Will read static table //tmp/cluster_sorted on the cluster in [2-5] tasks split by key.*key_bound")
    read_table_query = get_last_read_table_query()
    assert "row_index=" not in read_table_query
    assert "transaction_id=" not in read_table_query

    # A key range open on one side is split by rows.
    assert instance.query(f"SELECT count(), sum(a) FROM {clustered()} WHERE a >= 90") == f"10\t{sum(range(90, 100))}\n"
    instance.wait_for_log_line("Will read static table //tmp/cluster_sorted on the cluster in [2-9] tasks split by rows.*key_bound")
    read_table_query = get_last_read_table_query()
    assert 'key_bound=[">=";[90]];row_index=' in read_table_query
    assert instance.query(f"SELECT count() FROM {clustered()} WHERE a > 1000") == "0\n"

    # A single key is one task.
    assert instance.query(f"SELECT b FROM {clustered()} WHERE a = 42") == "value-42\n"
    instance.wait_for_log_line("Will read static table //tmp/cluster_sorted on the cluster in 1 tasks split by rows")

    # With the lock the tasks read under its transaction.
    assert instance.query(query.format(clustered(", use_lock = 1"))) == expected
    read_table_query = get_last_read_table_query()
    assert "transaction_id=" in read_table_query

    # `partition_tables` splits the key range by the data weight of the read columns.
    assert instance.query(query.format(clustered(", cluster_partition_tables = 1"))) == expected
    instance.wait_for_log_line("Will read static table //tmp/cluster_sorted on the cluster in .*by partition_tables.*key_bound")
    yt.remove_table(table_path)


def test_ytsaurus_cluster_dynamic_table_rejected(started_cluster):
    table_path = "//tmp/cluster_dynamic"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(
        table_path,
        '{"a":10,"b":"20"}',
        dynamic=True,
        schema={"a": "int32", "b": "string"},
        retry_count=5,
    )
    error = instance.query_and_get_error(
        f"SELECT * FROM ytsaurusCluster('yt_test', '{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}', 'a Int32, b String')"
    )
    assert "ytsaurusCluster reads only static tables" in error
    yt.remove_table(table_path)


def test_ytsaurus_cluster_hiding_credentials(started_cluster):
    table_path = "//tmp/cluster_secret"
    yt = YTsaurusCLI(started_cluster, instance, yt_uri_helper.host, yt_uri_helper.port)
    yt.create_table(table_path, '{"a":1}', dynamic=False, schema={"a": "int32"})
    instance.query(
        f"SELECT * FROM ytsaurusCluster('yt_test', '{yt_uri_helper.uri}', '{table_path}', '{yt_uri_helper.token}', 'a Int32') "
        "SETTINGS log_comment = 'ytsaurus_cluster_secret'"
    )
    instance.query("SYSTEM FLUSH LOGS")
    # The initiator and the secondary queries on the nodes: none of them shows the token.
    logged = instance.query(
        "SELECT query FROM system.query_log WHERE log_comment = 'ytsaurus_cluster_secret' AND type = 'QueryFinish'"
    )
    assert logged.count("[HIDDEN]") >= 3
    assert yt_uri_helper.token not in logged
    yt.remove_table(table_path)
