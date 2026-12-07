"""I1-04 Retail Gold backend for the v21.14 Airflow stage contract."""
from contextlib import contextmanager
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
from datetime import timedelta

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

import retail_receipt as r

ROOT = Path(__file__).resolve().parent
STAGES = ("extract", "commit_bronze", "refresh_silver", "compute_impact",
          "refresh_gold", "check_quality", "publish")
MODELS = {"daily_sales", "order_tier", "orders_by_tier"}
LOCK = 104_2114_04
MODEL = (ROOT / "model.sql").read_text()
BUILD_SHA256 = r.digest({
    name: sha256((ROOT / name).read_bytes()).hexdigest()
    for name in ("model.sql", "schema.sql", "retail_gold_backend.py", "retail_receipt.py",
                 "retail_live_factory.py", "retail_live_receipts.py", "retail_oracle.py",
                 "retail_source_oracle.py")
})


class Backend:
    def __init__(self, *, mart_dsn, receipt_reader, bronze_reader, binding):
        r.validate_binding(binding)
        self.dsn = mart_dsn
        self.receipts = receipt_reader
        self.bronze = bronze_reader
        self.binding = binding
        self.approval = r.digest([r.REVISION, binding, BUILD_SHA256])

    @contextmanager
    def transaction(self, *, readonly=False):
        with psycopg.connect(self.dsn, row_factory=dict_row) as conn:
            if readonly:
                conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            conn.execute("SET LOCAL search_path TO pg_catalog, pg_temp")
            conn.execute("SET LOCAL TIME ZONE 'UTC'")
            conn.execute("SET LOCAL DateStyle TO 'ISO, YMD'")
            if not readonly:
                conn.execute("SET LOCAL synchronous_commit TO on")
            yield conn

    def approved(self, conn):
        row = conn.execute("SELECT retail_gold_ctl.locked_approval() AS approval").fetchone()
        r.require(row["approval"] == self.approval, "Retail approval changed")

    @staticmethod
    def head(conn, lock=False):
        statement = "SELECT version, receipt FROM retail_gold_ctl.head WHERE singleton"
        return conn.execute(statement + (" FOR UPDATE" if lock else "")).fetchone()

    def read_pin(self, dag, run, start, end):
        pin = self.receipts.receipt(r.generation(dag, run))
        r.validate(pin, self.binding, dag, run, start, end)
        return pin

    def forward(self, pin, published):
        if not published:
            return
        old = published["input"]
        r.require(old["binding_id"] == pin["binding_id"] and old["baseline"] == pin["baseline"]
                  and r.timestamp(old["interval_end"]) <= r.timestamp(pin["interval_end"]),
                  "Retail publication would change baseline or reverse interval")
        before, after = old["entity"]["batches"], pin["entity"]["batches"]
        a, b = old["item"], pin["item"]
        r.require(before == after[:len(before)] and a["rows"] <= b["rows"]
                  and r.timestamp(a["watermark"]) <= r.timestamp(b["watermark"]),
                  "Retail capture lane regressed")
        if a["snapshot"] == b["snapshot"]:
            r.require((a["rows"], a["sha256"]) == (b["rows"], b["sha256"]),
                      "Retail item proof changed for the same snapshot")
        else:
            r.require(r.timestamp(a["watermark"]) < r.timestamp(b["watermark"]) and a["rows"] < b["rows"]
                      and b["snapshot"] is not None and (a["snapshot"] is None or
                      self.bronze.ancestor(b["snapshot"], a["snapshot"], self.binding["iceberg"]["item"])),
                      "Retail item snapshot is outside published lineage")
        if before == after and a["snapshot"] == b["snapshot"]:
            r.require(old["source_state"] == pin["source_state"], "state changed without capture progress")

    def stage_ref(self, name, state):
        return f'{state["generation"]}:{name}:{r.digest([state["pin_hash"], state["base_version"]])}'

    def run_stage(self, stage, *, dag_id, run_id, data_interval_start, data_interval_end, previous):
        r.require(dag_id == "batch_refresh" and stage in STAGES and run_id,
                  "Retail stage requires batch_refresh run identity")
        start, end = r.timestamp(data_interval_start), r.timestamp(data_interval_end)
        gen = r.generation(dag_id, run_id)
        target = STAGES.index(stage)
        with self.transaction() as conn:
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 104))", (gen,))
            self.approved(conn)
            state = conn.execute("SELECT * FROM retail_gold_work.run WHERE generation=%s",
                                 (gen,)).fetchone()
            if stage == "extract":
                r.require(previous is None, "extract has an unexpected predecessor")
                pin = self.read_pin(dag_id, run_id, start, end)
                pinned = r.digest(pin)
                if state is None:
                    head = self.head(conn)
                    self.forward(pin, head["receipt"])
                    state = conn.execute("""
                        INSERT INTO retail_gold_work.run VALUES (%s,%s,%s,%s,'extract')
                        RETURNING *
                    """, (gen, Jsonb(pin), pinned, head["version"])).fetchone()
                r.require(state["pin_hash"] == pinned, "run receipt changed")
            else:
                r.require(state is not None and r.digest(state["pin"]) == state["pin_hash"],
                          "Retail run pin missing or mutated")
                r.validate(state["pin"], self.binding, dag_id, run_id, start, end)
                prior = STAGES[target - 1]
                r.require(previous and previous.get("ref") == self.stage_ref(prior, state)
                          and STAGES.index(state["phase"]) >= target - 1,
                          "Retail predecessor missing or from another run")
                if stage == "publish":
                    r.require(previous.get("passed") is True, "Retail publish requires passed quality")
                if STAGES.index(state["phase"]) < target:
                    getattr(self, stage)(conn, state)
                    conn.execute("UPDATE retail_gold_work.run SET phase=%s WHERE generation=%s",
                                 (stage, gen))
            result = {"ref": self.stage_ref(stage, state)}
            if stage == "check_quality":
                result["passed"] = True
            return result

    def commit_bronze(self, conn, state):
        # I1-03 owns the Bronze write and ACK. Load only the frozen baseline snapshot.
        gen, pin = state["generation"], state["pin"]
        base = pin["baseline"]
        with conn.cursor().copy("COPY retail_gold_work.silver FROM STDIN") as copy:
            for table, key, payload in r.baseline_rows(self.bronze, self.binding, base):
                copy.write_row((gen, table, key, payload))
        for table, proof in base["tables"].items():
            count, keys, payloads = 0, sha256(), sha256()
            with conn.cursor(name=f"base_{table}") as cursor:
                cursor.execute("""
                    SELECT row_key, payload FROM retail_gold_work.silver
                    WHERE generation=%s AND relation=%s ORDER BY
                    CASE WHEN relation='order_items' THEN (payload::jsonb->>'line_no')::bigint END,
                    (payload::jsonb->>%s) COLLATE "C"
                """, (gen, table, r.KEYS[table][0]))
                for row in cursor:
                    item = json.loads(row["payload"])
                    fields = ((item["line_no"], item["order_id"], item["event_id"])
                              if table == "order_items" else (item[r.KEYS[table][0]],))
                    values = tuple(map(str, fields))
                    r.require(all(not any(ch in value for ch in "\t\r\n") for value in values),
                              "invalid baseline key for I1-02 proof")
                    keys.update(("\t".join(values) + "\n").encode())
                    payloads.update(sha256(row["payload"].encode()).digest())
                    count += 1
            r.require((count, keys.hexdigest(), payloads.hexdigest()) ==
                      (proof["rows"], proof["sha256"], proof["payload_sha256"]),
                      f"I1-03 baseline proof differs for {table}")

    @staticmethod
    def apply(conn, gen, table, op, before, after):
        r.require((op, before is not None, after is not None) in {
            ("INSERT", False, True), ("UPDATE", True, True), ("DELETE", True, False)
        }, "invalid Bronze change images")
        if before is not None:
            deleted = conn.execute("""
                DELETE FROM retail_gold_work.silver WHERE generation=%s AND relation=%s
                AND row_key=%s AND payload=%s
            """, (gen, table, r.key(table, before), r.encode(before)))
            r.require(deleted.rowcount == 1, "Bronze before image differs from Silver state")
        if after is not None:
            conn.execute("INSERT INTO retail_gold_work.silver VALUES (%s,%s,%s,%s)",
                         (gen, table, r.key(table, after), r.encode(after)))

    def entity_changes(self, conn, gen, pin):
        transitions = []
        for row, table, before, after in r.entity_rows(self.bronze, self.binding, pin):
            self.apply(conn, gen, table, row["op"], before, after)
            if row["data_origin"] == "simulated_change":
                transitions.append((row["key"], r.timestamp(row["committed_at"]),
                                    row["end_lsn"], row["ordinal"], after and after["tier"]))
        transitions.sort(key=lambda v: (v[0], v[1], r.lsn(v[2]), v[3]))
        with conn.cursor().copy("COPY retail_gold_work.customer_versions FROM STDIN") as copy:
            for i, (customer, start, _, _, tier) in enumerate(transitions):
                following = transitions[i + 1] if i + 1 < len(transitions) else None
                end = following[1] if following and following[0] == customer else None
                r.require(end is None or start < end, "multiple D-22 transitions at one commit instant")
                if tier is not None:
                    copy.write_row((gen, customer, tier, start, end, "simulated_change"))

    def refresh_silver(self, conn, state):
        gen, pin = state["generation"], state["pin"]
        self.entity_changes(conn, gen, pin)
        with conn.cursor().copy("COPY retail_gold_work.silver FROM STDIN") as copy:
            for payload in r.item_rows(self.bronze, self.binding, pin):
                copy.write_row((gen, "order_items", r.key("order_items", payload), r.encode(payload)))
        for table, proof in pin["source_state"].items():
            count, checksum = 0, sha256()
            with conn.cursor(name=f"silver_{table}") as cursor:
                cursor.execute("""SELECT row_key, payload FROM retail_gold_work.silver
                    WHERE generation=%s AND relation=%s ORDER BY row_key COLLATE "C"
                """, (gen, table))
                for row in cursor:
                    checksum.update((r.encode([row["row_key"], row["payload"]]) + "\n").encode())
                    count += 1
            r.require((count, checksum.hexdigest()) == (proof["rows"], proof["sha256"]),
                      f"Silver differs from same-boundary source proof for {table}")

    @staticmethod
    def compute_impact(conn, state):
        # Complete recompute mode covers moved dates, removed keys, and customer history.
        conn.execute("UPDATE retail_gold_work.run SET impact=%s WHERE generation=%s",
                     (Jsonb({"mode": "full_recompute"}), state["generation"]))

    @staticmethod
    def refresh_gold(conn, state):
        gen = state["generation"]
        conn.execute("SELECT set_config('retail_work.generation', %s, true)", (gen,))
        conn.execute("""
            CREATE TEMP VIEW orders AS
            SELECT p->>'order_id' AS order_id, p->>'customer_id' AS customer_id,
                   (p->>'created_at')::timestamptz AS created_at,
                   (p->>'paid_at')::timestamptz AS paid_at,
                   p->>'action' AS action, p->>'data_origin' AS origin
            FROM (SELECT payload::jsonb AS p FROM retail_gold_work.silver
                  WHERE generation=current_setting('retail_work.generation') AND relation='orders') s;
            CREATE TEMP VIEW items AS
            SELECT p->>'order_id' AS order_id, (p->>'line_no')::bigint AS line_no,
                   p->>'event_id' AS event_id, p->>'product_id' AS product_id,
                   p->>'customer_id' AS customer_id, (p->>'created_at')::timestamptz AS created_at,
                   (p->>'event_date')::date AS day, p->>'action' AS action,
                   (p->>'quantity')::numeric AS quantity, (p->>'unit_price')::numeric AS unit_price,
                   p->>'sheet_name' AS sheet_name, (p->>'xlsx_row')::integer AS xlsx_row,
                   p->>'data_origin' AS origin
            FROM (SELECT payload::jsonb AS p FROM retail_gold_work.silver
                  WHERE generation=current_setting('retail_work.generation') AND relation='order_items') s;
            CREATE TEMP VIEW products AS
            SELECT payload::jsonb->>'product_id' AS product_id FROM retail_gold_work.silver
            WHERE generation=current_setting('retail_work.generation') AND relation='products';
        """)
        checks = (
            ("invalid order or paid_at", """
                SELECT 1 FROM pg_temp.orders WHERE (
                    created_at IS NOT NULL AND isfinite(created_at) AND origin='real'
                    AND CASE WHEN left(order_id,1) IN ('C','c')
                        THEN action='cancel' AND paid_at IS NULL
                        ELSE action='sale' AND paid_at=created_at END
                ) IS NOT TRUE LIMIT 1
            """),
            ("invalid item date, origin, or relationship", """
                SELECT 1 FROM pg_temp.items i LEFT JOIN pg_temp.orders o USING (order_id)
                LEFT JOIN pg_temp.products p USING (product_id)
                WHERE (o.order_id IS NOT NULL AND p.product_id IS NOT NULL
                    AND i.day=(i.created_at AT TIME ZONE 'Europe/London')::date
                    AND isfinite(i.created_at) AND i.action=o.action AND i.origin='real'
                    AND i.customer_id IS NOT DISTINCT FROM o.customer_id
                    AND i.quantity IS NOT NULL AND i.unit_price IS NOT NULL
                    AND i.event_id<>'' AND i.sheet_name<>'' AND i.xlsx_row>1
                ) IS NOT TRUE LIMIT 1
            """),
            ("duplicate item event_id or physical line_no", """
                SELECT 1 FROM pg_temp.items GROUP BY event_id HAVING count(*)>1
                UNION ALL SELECT 1 FROM pg_temp.items GROUP BY line_no HAVING count(*)>1 LIMIT 1
            """),
            ("order header differs from earliest line time", """
                SELECT 1 FROM pg_temp.orders o LEFT JOIN
                    (SELECT order_id, min(created_at) AS first FROM pg_temp.items GROUP BY order_id) i
                USING (order_id) WHERE o.created_at IS DISTINCT FROM i.first LIMIT 1
            """),
            ("overlapping customer versions", """
                SELECT 1 FROM (
                    SELECT valid_from, lag(valid_to, 1, '-infinity') OVER
                        (PARTITION BY customer_id ORDER BY valid_from) AS previous_end
                    FROM retail_gold_work.customer_versions
                    WHERE generation=current_setting('retail_work.generation')
                ) v WHERE previous_end IS NULL OR previous_end > valid_from LIMIT 1
            """),
        )
        for error, query in checks:
            r.require(conn.execute(query).fetchone() is None, error)
        conn.execute(MODEL, {"generation": gen})
        conn.execute("""
            INSERT INTO retail_gold_work.candidate
            SELECT %s, 'orders_by_tier', value->>1, jsonb_build_array(count(*), 'simulated_change')
            FROM retail_gold_work.candidate WHERE generation=%s AND model='order_tier'
            GROUP BY value->>1
        """, (gen, gen))

    @staticmethod
    def fingerprint(conn, gen=None):
        if gen is None:
            query, args = "SELECT model,row_key,value::text FROM gold_online_retail_ii.rows", ()
        else:
            query, args = ("SELECT model,row_key,value::text FROM retail_gold_work.candidate "
                           "WHERE generation=%s"), (gen,)
        checksum, count = sha256(), 0
        with conn.cursor(name="gold_fingerprint") as cursor:
            cursor.execute(query + ' ORDER BY model COLLATE "C",row_key COLLATE "C"', args)
            for row in cursor:
                checksum.update((r.encode([row["model"], row["row_key"], row["value"]]) + "\n").encode())
                count += 1
        return dict(sha256=checksum.hexdigest(), rows=count)

    def compare_oracle(self, conn, pin, gen=None):
        models = self.receipts.oracle(pin)
        r.require(set(models) == MODELS and all(isinstance(v, list) for v in models.values()),
                  "independent oracle model set differs")
        conn.execute("""CREATE TEMP TABLE recomputed (
                         model text, row_key text, value jsonb NOT NULL,
                         PRIMARY KEY(model,row_key)) ON COMMIT DROP""")
        with conn.cursor().copy("COPY pg_temp.recomputed FROM STDIN") as copy:
            for model, rows in models.items():
                for key, values in rows:
                    r.require(isinstance(key, str) and key and isinstance(values, list)
                              and len(values) == {"daily_sales": 5, "order_tier": 7,
                                                 "orders_by_tier": 2}[model],
                              "invalid independent oracle row")
                    copy.write_row((model, key, Jsonb(values, dumps=r.encode)))
        conn.execute("""
            UPDATE pg_temp.recomputed SET value=jsonb_build_array(value->0,value->1,
                   (value->>2)::numeric,(value->>3)::numeric,value->4)
            WHERE model='daily_sales'
        """)
        conn.execute("""
            UPDATE pg_temp.recomputed SET value=jsonb_build_array((value->>0)::timestamptz,
                   value->1,(value->>2)::timestamptz,(value->>3)::timestamptz,
                   value->4,value->5,value->6)
            WHERE model='order_tier'
        """)
        if gen is None:
            query, args = "SELECT model,row_key,value FROM gold_online_retail_ii.rows", ()
        else:
            query, args = ("SELECT model,row_key,value FROM retail_gold_work.candidate "
                           "WHERE generation=%s"), (gen,)
        # Two-sided EXCEPT ALL covers every key and value, including impact-external rows.
        return conn.execute("""
            WITH actual AS (""" + query + """),
            expected AS (SELECT model,row_key,value FROM pg_temp.recomputed),
            extra AS (TABLE actual EXCEPT ALL TABLE expected),
            missing AS (TABLE expected EXCEPT ALL TABLE actual)
            SELECT (SELECT count(*) FROM extra) AS extra,
                   (SELECT count(*) FROM missing) AS missing
        """, args).fetchone()

    def quality(self, state, proof):
        return {"passed": True, "candidate_ref": self.stage_ref("refresh_gold", state),
                "pin_sha256": state["pin_hash"], "base_version": state["base_version"],
                "oracle_sha256": state["pin"]["oracle_sha256"], "approval_sha256": self.approval,
                "build_sha256": BUILD_SHA256, "candidate": proof}

    def check_quality(self, conn, state):
        gen = state["generation"]
        delta = self.compare_oracle(conn, state["pin"], gen)
        r.require(delta == {"extra": 0, "missing": 0}, f"full recompute differs: {delta}")
        proof = self.fingerprint(conn, gen)
        conn.execute("""UPDATE retail_gold_work.run SET candidate_sha256=%s,quality=%s
                        WHERE generation=%s""", (proof["sha256"], Jsonb(self.quality(state, proof)), gen))

    def publish(self, conn, state):
        gen, pin = state["generation"], state["pin"]
        conn.execute("SELECT pg_advisory_xact_lock(%s::bigint)", (LOCK,))
        head = self.head(conn, lock=True)
        r.require(head["version"] == state["base_version"], "Gold base version changed; start a new run")
        self.forward(pin, head["receipt"])
        conn.execute("LOCK TABLE retail_gold_work.candidate IN SHARE MODE")
        proof = self.fingerprint(conn, gen)
        r.require(state["candidate_sha256"] == proof["sha256"]
                  and state["quality"] == self.quality(state, proof), "Gold quality evidence changed")
        r.require(r.digest(self.read_pin(pin["dag_id"], pin["run_id"],
                                        r.timestamp(pin["interval_start"]),
                                        r.timestamp(pin["interval_end"]))) == state["pin_hash"],
                  "I1-03 receipt changed before publication")
        self.approved(conn)
        version = head["version"] + 1
        receipt = dict(version=version, base_version=head["version"], generation=gen,
                       publication_ref=self.stage_ref("publish", state), quality=state["quality"],
                       input=pin, gold=proof, mode="full_recompute")
        conn.execute("INSERT INTO retail_gold_ctl.publication VALUES (%s,%s,%s)",
                     (version, gen, Jsonb(receipt)))
        conn.execute("""
            INSERT INTO retail_gold_ctl.applied_key
            SELECT %s, coalesce(c.model,p.model), coalesce(c.row_key,p.row_key)
            FROM gold_online_retail_ii.rows p FULL JOIN (
                SELECT model,row_key,value FROM retail_gold_work.candidate WHERE generation=%s
            ) c USING (model,row_key) WHERE c.value IS DISTINCT FROM p.value
        """, (version, gen))
        conn.execute("DELETE FROM gold_online_retail_ii.rows")
        conn.execute("""
            INSERT INTO gold_online_retail_ii.rows SELECT model,row_key,value
            FROM retail_gold_work.candidate WHERE generation=%s
        """, (gen,))
        r.require(self.fingerprint(conn) == proof, "published rows differ before commit")
        conn.execute("UPDATE retail_gold_ctl.head SET version=%s, receipt=%s WHERE singleton",
                     (version, Jsonb(receipt)))
        conn.execute("UPDATE retail_gold_work.run SET publication=%s WHERE generation=%s",
                     (Jsonb(receipt), gen))

    def run_daily_close(self, *, dag_id, run_id, data_interval_start, data_interval_end):
        start, end = r.timestamp(data_interval_start), r.timestamp(data_interval_end)
        r.require(dag_id == "batch_daily_close" and start == start.replace(hour=0, minute=0,
                  second=0, microsecond=0) and end - start == timedelta(days=1),
                  "daily close requires its complete UTC partition")
        pin = self.read_pin(dag_id, run_id, start, end)
        with self.transaction() as conn:
            self.approved(conn)
            conn.execute("SELECT pg_advisory_xact_lock(%s::bigint)", (LOCK,))
            head = self.head(conn, lock=True)
            r.require(head["version"] and head["receipt"]["input"]["boundary"] == pin["boundary"]
                      and head["receipt"]["quality"]["approval_sha256"] == self.approval,
                      "daily oracle must pin the published Retail boundary and model")
            version, close_day = head["version"], start.date()
            previous = conn.execute("""SELECT receipt FROM retail_gold_ctl.daily_close
                WHERE close_day=%s AND approval_sha256=%s AND version=%s
            """, (close_day, self.approval, version)).fetchone()
            if previous:
                r.require(previous["receipt"]["oracle_sha256"] == pin["oracle_sha256"],
                          "daily oracle differs from the stored close")
                return previous["receipt"]
            delta = self.compare_oracle(conn, pin)
            observed = self.fingerprint(conn)
            passed = delta == {"extra": 0, "missing": 0} and observed == head["receipt"]["gold"]
            receipt = dict(ref=pin["generation"], version=version, passed=passed,
                           day=close_day.isoformat(), boundary=pin["boundary"],
                           oracle_sha256=pin["oracle_sha256"], differences=delta,
                           published=head["receipt"]["gold"], observed=observed)
            conn.execute("INSERT INTO retail_gold_ctl.daily_close VALUES (%s,%s,%s,%s)",
                         (close_day, self.approval, version, Jsonb(receipt)))
            if not passed:
                conn.execute("INSERT INTO retail_gold_ctl.outbox VALUES (%s,%s,%s)",
                             (close_day, version, Jsonb(receipt)))
            return receipt


def make_backend(*, mart_dsn, receipt_reader, bronze_reader, binding):
    return Backend(mart_dsn=mart_dsn, receipt_reader=receipt_reader,
                   bronze_reader=bronze_reader, binding=binding)


def configured_backend():
    # This worker-only, Dev-owned entry point is never selected from Airflow run data.
    module, factory = os.environ["ELP_RETAIL_GOLD_FACTORY"].rsplit(":", 1)
    return getattr(import_module(module), factory)()


def run_stage(stage, **kwargs):
    return configured_backend().run_stage(stage, **kwargs)


def run_daily_close(**kwargs):
    receipt = configured_backend().run_daily_close(**kwargs)
    r.require(receipt["passed"], "Retail daily full recompute differs; see close outbox")
    return receipt


def read_publication(readonly_dsn, *, version=None):
    """Read the committed head and receipt in one read-only transaction."""
    with psycopg.connect(readonly_dsn, row_factory=dict_row) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        if version is None:
            return Backend.head(conn)
        return conn.execute("SELECT version,receipt FROM retail_gold_ctl.publication WHERE version=%s",
                            (version,)).fetchone()
