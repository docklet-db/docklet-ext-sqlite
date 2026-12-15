use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use docklet_driver_api::*;
use docklet_ext_sqlite::{format_ddl_stmt, is_read_sql, parse_trigger_header, transaction_control, SqliteDriver};

struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12; x ^= x << 25; x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn range(&mut self, n: usize) -> usize { (self.next_u64() as usize) % n }
    fn pick<'a, T>(&mut self, s: &'a [T]) -> &'a T { &s[self.range(s.len())] }
}

fn q(id: &str, sql: &str, allow_mutation: bool) -> QueryRequest {
    QueryRequest { query_id: QueryId(id.into()), sql: sql.into(), max_rows: 100, allow_mutation }
}

#[test]
fn prop_read_only_enforced_memory_and_file() {
    futures_executor::block_on(async {
        let driver = SqliteDriver::new();
        // 1. In-memory read_only connection blocks every mutation AND PRAGMA query_only / parens bypasses.
        let mem = driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: true }, None).await.unwrap();
        for (i, sql) in [
            "CREATE TABLE t (id INT)",
            "CREATE TEMP TABLE tmp (id INT)",
            "PRAGMA query_only = OFF",
            "PRAGMA query_only(0)",
            "PRAGMA query_only(table_info)",
            "PRAGMA user_version = 99",
            "PRAGMA user_version(table_info)",
            "PRAGMA application_id(table_info)",
            "PRAGMA wal_checkpoint(table_info)",
            "PRAGMA optimize(table_info)",
            "PRAGMA main.user_version(table_info)",
            "BEGIN IMMEDIATE",
            "BEGIN EXCLUSIVE",
            "VACUUM INTO '/tmp/docklet_ro_escape.db'",
        ].into_iter().enumerate() {
            let err = driver.execute_query(&mem.id, q(&format!("ro{i}"), sql, true)).await.unwrap_err();
            assert!(matches!(err, DatabaseError::Query { .. }), "expected readonly error for {sql}, got {err:?}");
        }
        // Blank/comment-only SQL and BEGIN [DEFERRED] snapshot transactions work in read_only mode, while writes stay blocked.
        let blank = driver.execute_query(&mem.id, q("ro_blank", "  -- comment only\n", false)).await.unwrap();
        assert!(blank.rows.is_empty());
        let beg = driver.execute_query(&mem.id, q("ro_beg", "BEGIN DEFERRED", false)).await.unwrap();
        assert!(beg.in_transaction);
        assert!(driver.execute_query(&mem.id, q("sel", "SELECT 1", false)).await.is_ok());
        assert!(driver.execute_query(&mem.id, q("ro_in_tx_w", "CREATE TABLE blocked (id INT)", true)).await.is_err());
        let end = driver.execute_query(&mem.id, q("ro_end", "ROLLBACK", false)).await.unwrap();
        assert!(!end.in_transaction);
        driver.disconnect(&mem.id).await.unwrap();

        // 2. Real temp file DB opened read_only allows reads and rejects all writes.
        let tmp_path = std::env::temp_dir().join(format!("docklet_ro_prop_{}.db", std::process::id()));
        let _ = std::fs::remove_file(&tmp_path);
        let rw = driver.connect(ConnectionConfig::Sqlite { path: tmp_path.clone(), read_only: false }, None).await.unwrap();
        driver.execute_query(&rw.id, q("init1", "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)", true)).await.unwrap();
        driver.execute_query(&rw.id, q("init2", "INSERT INTO items VALUES (1, 'ok')", true)).await.unwrap();
        driver.disconnect(&rw.id).await.unwrap();

        let ro = driver.connect(ConnectionConfig::Sqlite { path: tmp_path.clone(), read_only: true }, None).await.unwrap();
        let beg_f = driver.execute_query(&ro.id, q("f_beg", "BEGIN", false)).await.unwrap();
        assert!(beg_f.in_transaction);
        let res = driver.execute_query(&ro.id, q("r1", "SELECT name FROM items", false)).await.unwrap();
        assert_eq!(res.rows[0].0[0], Value::Text("ok".into()));
        assert!(driver.execute_query(&ro.id, q("w1", "INSERT INTO items VALUES (2, 'no')", true)).await.is_err());
        assert!(driver.execute_query(&ro.id, q("w2", "CREATE TEMP TABLE tt (a INT)", true)).await.is_err());
        let cm_f = driver.execute_query(&ro.id, q("f_cm", "COMMIT", false)).await.unwrap();
        assert!(!cm_f.in_transaction);
        driver.disconnect(&ro.id).await.unwrap();
        let _ = std::fs::remove_file(&tmp_path);
    });
}

#[test]
fn prop_sqlite_sql_classifier_and_pragma_allowlist() {
    let mut rng = Rng(0x5011_7E01);
    let write_pragmas = ["user_version", "query_only", "foreign_keys", "journal_mode", "synchronous", "cache_size", "application_id"];
    let inspect_pragmas = ["table_info", "table_xinfo", "index_list", "foreign_key_list", "integrity_check"];
    let prefixes = ["", "\u{FEFF}", "-- c\n", "/* c */ "];
    for _ in 0..100 {
        let p = *rng.pick(&prefixes);
        let wp = *rng.pick(&write_pragmas);
        let ip = *rng.pick(&inspect_pragmas);
        assert!(!is_read_sql(&format!("{p}PRAGMA {wp} = 1")), "assignment must be mutation");
        assert!(!is_read_sql(&format!("{p}PRAGMA {wp}(1)")), "parenthesized write PRAGMA {wp}(1) must be mutation");
        assert!(!is_read_sql(&format!("{p}PRAGMA {wp}({ip})")), "PRAGMA {wp}({ip}) bypass must be mutation");
        assert!(!is_read_sql(&format!("{p}PRAGMA main.{wp}({ip})")), "schema-qualified PRAGMA {wp}({ip}) bypass must be mutation");
        assert!(!is_read_sql(&format!("{p}PRAGMA main.{wp}(0)")), "schema-qualified write PRAGMA must be mutation");
        assert!(!is_read_sql(&format!("{p}PRAGMA wal_checkpoint({ip})")), "wal_checkpoint({ip}) bypass must be mutation");
        assert!(!is_read_sql(&format!("{p}PRAGMA optimize({ip})")), "optimize({ip}) bypass must be mutation");
        assert!(!is_read_sql(&format!("{p}PRAGMA main {wp}")), "PRAGMA without dot separator must be rejected");
        assert!(is_read_sql(&format!("{p}PRAGMA {wp}")), "bare read PRAGMA {wp} must be read");
        assert!(is_read_sql(&format!("{p}PRAGMA main.{wp}")), "schema-qualified bare read PRAGMA must be read");
        assert!(is_read_sql(&format!("{p}PRAGMA {ip}('users')")), "inspection PRAGMA {ip} must be read");
        assert!(is_read_sql(&format!("{p}PRAGMA main.{ip}('users')")), "schema-qualified inspection PRAGMA must be read");
        assert!(!is_read_sql(&format!("{p}PRAGMA optimize")));
        assert!(!is_read_sql(&format!("{p}PRAGMA wal_checkpoint(TRUNCATE)")));
        assert!(!is_read_sql(&format!("{p}WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d")));
        assert!(!is_read_sql(&format!("{p}SELECT 1; DROP TABLE t")));
        assert!(is_read_sql(&format!("{p}SELECT 'DROP TABLE t; PRAGMA query_only(0)'")));
        assert!(is_read_sql(&format!("{p}SELECT [a; b] FROM t")), "bracket ident with semicolon must stay read");
        assert!(is_read_sql(&format!("{p}WITH c AS (SELECT [update] FROM t) SELECT * FROM c")), "bracket ident keyword in CTE must stay read");
        assert_eq!(transaction_control(&format!("{p}ROLLBACK\tTO\tsp1")), None);
        assert_eq!(transaction_control(&format!("{p}COMMIT; SELECT 1")), None);
        assert_eq!(transaction_control(&format!("{p}COMMIT TRANSACTION;")), Some("commit"));
    }

    // Real SQLite execution with [bracket] quoted identifiers containing semicolons & write keywords.
    futures_executor::block_on(async {
        let driver = SqliteDriver::new();
        let sum = driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: false }, None).await.unwrap();
        let cid = &sum.id;
        driver.execute_query(cid, q("mkb", "CREATE TABLE t ([a; b] TEXT, [update] INT)", true)).await.unwrap();
        driver.execute_query(cid, q("insb", "INSERT INTO t VALUES ('ok', 42)", true)).await.unwrap();
        let r1 = driver.execute_query(cid, q("sb1", "SELECT [a; b] FROM t", false)).await.unwrap();
        assert_eq!(r1.rows[0].0[0], Value::Text("ok".into()));
        let r2 = driver.execute_query(cid, q("sb2", "WITH c AS (SELECT [update] FROM t) SELECT * FROM c", false)).await.unwrap();
        assert_eq!(r2.rows[0].0[0], Value::Int(42));
        driver.disconnect(cid).await.unwrap();
    });
}

#[test]
fn prop_composite_pk_order_implicit_fk_case_insensitive_views_and_triggers() {
    futures_executor::block_on(async {
        let mut rng = Rng(0x5011_7E02);
        let driver = SqliteDriver::new();
        let sum = driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: false }, None).await.unwrap();
        let cid = &sum.id;

        for i in 0..20 {
            let p_tbl = format!("Parent_{i}");
            let c_tbl = format!("Child_{i}");
            let v_name = format!("MixedView_{i}");
            let (pk1, pk2) = if rng.next_u64() & 1 == 0 { ("col_b", "col_a") } else { ("col_c", "col_a") };
            driver.execute_query(cid, q(&format!("p{i}"), &format!(
                "CREATE TABLE {p_tbl} (col_a INT, col_b INT, col_c INT, PRIMARY KEY ({pk1}, {pk2}))"
            ), true)).await.unwrap();
            // Implicit REFERENCES parent (no column list) must resolve to parent's composite PK in PK order.
            driver.execute_query(cid, q(&format!("c{i}"), &format!(
                "CREATE TABLE {c_tbl} (x INT, y INT, FOREIGN KEY (x, y) REFERENCES {p_tbl} ON DELETE CASCADE)"
            ), true)).await.unwrap();
            driver.execute_query(cid, q(&format!("v{i}"), &format!(
                "CREATE VIEW {v_name} AS SELECT col_a FROM {p_tbl}"
            ), true)).await.unwrap();

            let p_det = driver.describe_details(cid, "main", &p_tbl).await.unwrap();
            let pk = p_det.constraints.iter().find(|c| c.kind == ConstraintKind::PrimaryKey).unwrap();
            assert_eq!(pk.columns, vec![pk1.to_owned(), pk2.to_owned()], "composite PK order violated");

            let c_det = driver.describe_details(cid, "main", &c_tbl).await.unwrap();
            let fk = c_det.constraints.iter().find(|c| c.kind == ConstraintKind::ForeignKey).unwrap();
            assert_eq!(fk.references.as_ref().unwrap().columns, vec![pk1.to_owned(), pk2.to_owned()], "implicit FK target PK unresolved");

            // Case-insensitive lookup for mixed-case views.
            let desc = driver.describe_table(cid, "main", &v_name.to_lowercase()).await.unwrap();
            assert_eq!(desc.table.kind, ObjectKind::View);
            let ddl = driver.object_ddl(cid, "main", &v_name.to_uppercase()).await.unwrap();
            assert!(ddl.to_uppercase().contains("CREATE VIEW"));
        }

        // Trigger header parsing ignores keywords in trigger/table/column names and inside BEGIN ... END body.
        for (src, expected_timing, expected_event) in [
            ("CREATE TRIGGER trg_1 BEFORE INSERT ON t BEGIN DELETE FROM audit; UPDATE log SET x=1; END", "BEFORE", "INSERT"),
            ("CREATE TRIGGER trg_begin_after_delete BEFORE INSERT ON deleted_updates BEGIN UPDATE t SET a=1; END", "BEFORE", "INSERT"),
            ("CREATE TEMP TRIGGER IF NOT EXISTS main.trg_update AFTER DELETE ON insert_log BEGIN INSERT INTO x VALUES (1); END", "AFTER", "DELETE"),
            ("CREATE TEMPORARY TRIGGER \"after_insert_begin\" INSTEAD OF UPDATE OF delete_at, insert_by ON [delete_view] BEGIN SELECT 1; END", "INSTEAD OF", "UPDATE"),
            ("CREATE TRIGGER tr_default INSERT ON delete_table BEGIN SELECT 1; END", "BEFORE", "INSERT"),
            ("CREATE TRIGGER 触发器 AFTER UPDATE ON 用户 BEGIN DELETE FROM audit; END", "AFTER", "UPDATE"),
        ] {
            assert_eq!(parse_trigger_header(src), (expected_timing.into(), expected_event.into()), "failed for: {src}");
        }
    });
}

#[test]
fn prop_non_finite_floats_and_trailing_comment_ddl() {
    futures_executor::block_on(async {
        let driver = SqliteDriver::new();
        let sum = driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: false }, None).await.unwrap();
        let res = driver.execute_query(&sum.id, q("inf", "SELECT 1e999, -1e999, 3.14", false)).await.unwrap();
        let json = serde_json::to_string(&res).unwrap();
        let back: QueryResult = serde_json::from_str(&json).unwrap();
        assert_eq!(back.rows[0].0[0], Value::Text("Infinity".into()));
        assert_eq!(back.rows[0].0[1], Value::Text("-Infinity".into()));
        assert_eq!(back.rows[0].0[2], Value::Float(3.14));
    });

    // Trailing -- comment puts ';' on next line; quoted '--' stays on same line.
    assert!(format_ddl_stmt("CREATE TABLE t (a INT) -- trailing").ends_with("\n;"));
    assert!(format_ddl_stmt("CREATE TABLE t (a TEXT DEFAULT '--')").ends_with("');"));
}

#[test]
fn prop_manual_tx_syntax_error_vacuum_and_returning() {
    futures_executor::block_on(async {
        let driver = SqliteDriver::new();
        let sum = driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: false }, None).await.unwrap();
        let cid = &sum.id;
        driver.execute_query(cid, q("mk", "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", true)).await.unwrap();
        driver.set_auto_commit(cid, false).await.unwrap();

        // Syntax error must NOT leave an open empty transaction.
        assert!(driver.execute_query(cid, q("bad", "INSERT INTOO t VALUES (1, 'a')", true)).await.is_err());
        let check = driver.execute_query(cid, q("chk", "SELECT 1", false)).await.unwrap();
        assert!(!check.in_transaction, "syntax error opened empty tx");

        // VACUUM must NOT be wrapped in BEGIN.
        driver.execute_query(cid, q("vac", "VACUUM", true)).await.unwrap();

        // INSERT ... RETURNING returns both row AND rows_affected, and rollback reverts it.
        let ins = driver.execute_query(cid, q("ret", "INSERT INTO t VALUES (1, 'hi') RETURNING id, v", true)).await.unwrap();
        assert_eq!(ins.rows.len(), 1);
        assert_eq!(ins.rows_affected, Some(1));
        assert!(ins.in_transaction);
        driver.rollback(cid).await.unwrap();
        let after = driver.execute_query(cid, q("cnt", "SELECT COUNT(*) FROM t", false)).await.unwrap();
        assert_eq!(after.rows[0].0[0], Value::Int(0));
        assert!(!after.in_transaction);
    });
}

#[test]
fn prop_queued_cancel_and_disconnect_never_deadlock() {
    let driver = Arc::new(SqliteDriver::new());
    let sum = futures_executor::block_on(driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: false }, None)).unwrap();
    let cid = sum.id.clone();

    // Heavy query (~150ms) on q1; concurrently enqueue q2 and cancel q2.
    let heavy_sql = "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x < 2000000) SELECT SUM(x) FROM cnt";
    let (d1, c1) = (driver.clone(), cid.clone());
    let t1 = thread::spawn(move || futures_executor::block_on(d1.execute_query(&c1, q("q1", heavy_sql, false))));
    thread::sleep(Duration::from_millis(15));
    let (d2, c2) = (driver.clone(), cid.clone());
    let t2 = thread::spawn(move || futures_executor::block_on(d2.execute_query(&c2, q("q2", "SELECT 42", false))));
    thread::sleep(Duration::from_millis(10));
    let _ = futures_executor::block_on(driver.cancel_query(&cid, &QueryId("q2".into())));
    // q1 must NOT be killed by cancelling queued q2!
    let r1 = t1.join().unwrap();
    assert!(r1.is_ok(), "cancelling queued q2 killed active q1: {r1:?}");
    let r2 = t2.join().unwrap();
    assert!(matches!(r2, Err(DatabaseError::Cancelled { .. }) | Ok(_)));

    // Disconnect during an active query must interrupt it and return promptly (never deadlock).
    let (d3, c3) = (driver.clone(), cid.clone());
    let t3 = thread::spawn(move || futures_executor::block_on(d3.execute_query(&c3, q("q3", "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x < 50000000) SELECT SUM(x) FROM cnt", false))));
    thread::sleep(Duration::from_millis(20));
    let t0 = Instant::now();
    futures_executor::block_on(driver.disconnect(&cid)).unwrap();
    assert!(t0.elapsed() < Duration::from_secs(3), "disconnect deadlocked");
    let _ = t3.join();
}

#[test]
fn prop_trigger_header_parser_randomized_keyword_names() {
    let mut rng = Rng(0x5011_7E03);
    let temps = ["", "TEMP ", "TEMPORARY "];
    let if_ne = ["", "IF NOT EXISTS "];
    let schemas = ["", "main.", "\"main\".", "[main]."];
    let trig_names = ["trg_begin", "after_delete_insert", "\"begin\"", "[instead_of_update]", "update_on_begin"];
    let tbl_names = ["deleted_items", "insert_queue", "update_begin", "[delete_log]", "\"after_table\""];
    let timings = [("BEFORE", "BEFORE "), ("AFTER", "AFTER "), ("INSTEAD OF", "INSTEAD OF "), ("BEFORE", "")];
    let events = [("INSERT", "INSERT"), ("DELETE", "DELETE"), ("UPDATE", "UPDATE"), ("UPDATE", "UPDATE OF delete_col, insert_col")];

    for _ in 0..200 {
        let tmp = *rng.pick(&temps);
        let ine = *rng.pick(&if_ne);
        let sch = *rng.pick(&schemas);
        let tr = *rng.pick(&trig_names);
        let tbl = *rng.pick(&tbl_names);
        let (exp_timing, timing_sql) = *rng.pick(&timings);
        let (exp_event, event_sql) = *rng.pick(&events);
        let ddl = format!(
            "CREATE {tmp}TRIGGER {ine}{sch}{tr} {timing_sql}{event_sql} ON {tbl} BEGIN INSERT INTO x VALUES (1); DELETE FROM y; UPDATE z SET a=1; END"
        );
        assert_eq!(
            parse_trigger_header(&ddl),
            (exp_timing.into(), exp_event.into()),
            "trigger header mismatch for: {ddl}"
        );
    }
}

#[test]
fn prop_multi_statement_cancel_stops_subsequent_statements() {
    let driver = Arc::new(SqliteDriver::new());
    let sum = futures_executor::block_on(driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: false }, None)).unwrap();
    let cid = sum.id.clone();
    futures_executor::block_on(driver.execute_query(&cid, q("mk", "CREATE TABLE mark (v INT)", true))).unwrap();

    // Statement 1 is heavy; statement 2 inserts into `mark`. Cancelling mid-run must prevent statement 2.
    let script = "\
        WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x < 50000000) SELECT SUM(x) FROM cnt;\n\
        INSERT INTO mark VALUES (1);";
    let (d1, c1) = (driver.clone(), cid.clone());
    let handle = thread::spawn(move || futures_executor::block_on(d1.execute_query(&c1, q("ms_cancel", script, true))));
    thread::sleep(Duration::from_millis(25));
    let _ = futures_executor::block_on(driver.cancel_query(&cid, &QueryId("ms_cancel".into())));
    let res = handle.join().unwrap();
    assert!(matches!(res, Err(DatabaseError::Cancelled { .. })), "expected Cancelled, got {res:?}");

    let check = futures_executor::block_on(driver.execute_query(&cid, q("chk_mark", "SELECT COUNT(*) FROM mark", false))).unwrap();
    assert_eq!(check.rows[0].0[0], Value::Int(0), "statement after cancelled statement must not execute");
    futures_executor::block_on(driver.disconnect(&cid)).unwrap();
}
