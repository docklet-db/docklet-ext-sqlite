use std::path::PathBuf;

use docklet_driver_api::{
    ConnectionConfig, ConnectionId, DatabaseDriver, DatabaseError, DatabaseKind, ObjectKind,
    QueryId, QueryRequest, Value,
};
use docklet_ext_sqlite::SqliteDriver;
use futures_executor::block_on;

fn req(sql: &str, allow_mutation: bool) -> QueryRequest {
    QueryRequest {
        query_id: QueryId("q1".into()),
        sql: sql.into(),
        max_rows: 100,
        allow_mutation,
    }
}

#[test]
fn rejects_non_sqlite_config_and_unknown_connection() {
    let driver = SqliteDriver::new();
    let bad = ConnectionConfig::Postgres {
        host: "localhost".into(),
        port: 5432,
        database: "app".into(),
        user: "u".into(),
        ssl_mode: None,
    };
    assert!(matches!(
        block_on(driver.connect(bad, None)),
        Err(DatabaseError::InvalidConfig { .. })
    ));
    assert!(matches!(
        block_on(driver.disconnect(&ConnectionId("nope".into()))),
        Err(DatabaseError::UnknownConnection { .. })
    ));
}

#[test]
fn end_to_end_metadata_query_transactions_and_export() {
    let driver = SqliteDriver::new();
    let cfg = ConnectionConfig::Sqlite {
        path: PathBuf::from(":memory:"),
        read_only: false,
    };
    let summary = block_on(driver.connect(cfg, None)).expect("connect");
    assert_eq!(summary.kind, DatabaseKind::Sqlite);
    assert!(summary.server_version.as_deref().unwrap_or("").starts_with("SQLite "));
    let cid = summary.id;

    // Mutation without confirmation is refused.
    assert!(matches!(
        block_on(driver.execute_query(&cid, req("CREATE TABLE t (id INTEGER PRIMARY KEY)", false))),
        Err(DatabaseError::MutationNotConfirmed)
    ));

    // Create schema objects with FK, index, view, trigger.
    for ddl in [
        "CREATE TABLE departments (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
        "CREATE TABLE employees (id INTEGER PRIMARY KEY, name TEXT NOT NULL, dept_id INTEGER REFERENCES departments(id) ON DELETE SET NULL, salary REAL)",
        "CREATE INDEX idx_emp_dept ON employees(dept_id)",
        "CREATE VIEW emp_names AS SELECT id, name FROM employees",
        "CREATE TRIGGER trg_emp_ins AFTER INSERT ON employees BEGIN SELECT 1; END",
    ] {
        block_on(driver.execute_query(&cid, req(ddl, true))).expect(ddl);
    }

    let schemas = block_on(driver.list_schemas(&cid)).expect("schemas");
    assert!(schemas.iter().any(|s| s.name == "main"));

    let tables = block_on(driver.list_tables(&cid, "main")).expect("tables");
    assert_eq!(
        tables.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        vec!["departments", "employees"]
    );
    let views = block_on(driver.list_views(&cid, "main")).expect("views");
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].name, "emp_names");
    assert_eq!(views[0].kind, ObjectKind::View);

    let desc = block_on(driver.describe_table(&cid, "main", "employees")).expect("describe");
    assert_eq!(desc.columns.len(), 4);
    assert!(desc.columns[0].primary_key);
    assert_eq!(desc.columns[0].name, "id");

    let details = block_on(driver.describe_details(&cid, "main", "employees")).expect("details");
    assert!(details.indexes.iter().any(|i| i.name == "idx_emp_dept"));
    assert!(details.constraints.iter().any(|c| c.references.as_ref().is_some_and(|r| r.table == "departments")));
    assert_eq!(details.triggers.len(), 1);

    let dept_details = block_on(driver.describe_details(&cid, "main", "departments")).expect("dept details");
    assert_eq!(dept_details.referenced_by.len(), 1);
    assert_eq!(dept_details.referenced_by[0].table, "employees");

    let ddl = block_on(driver.object_ddl(&cid, "main", "employees")).expect("ddl");
    assert!(ddl.contains("CREATE TABLE employees"));
    assert!(ddl.contains("idx_emp_dept"));

    let objs = block_on(driver.list_objects(&cid, "main")).expect("list_objects");
    let emp_obj = objs.iter().find(|o| o.name == "employees").expect("emp obj");
    assert_eq!(emp_obj.references, vec!["departments"]);
    let exp = block_on(driver.export_ddl(&cid, "main", "TABLE", "employees")).expect("export_ddl");
    assert!(exp.ddl.contains("CREATE TABLE employees"));

    // Manual commit: insert, read inside tx, rollback, verify gone; then insert + commit.
    block_on(driver.set_auto_commit(&cid, false)).expect("manual commit");
    let ins = block_on(driver.execute_query(&cid, req("INSERT INTO departments (id, name) VALUES (1, 'Eng')", true))).expect("insert");
    assert!(ins.in_transaction);
    assert_eq!(ins.rows_affected, Some(1));

    let sel = block_on(driver.execute_query(&cid, req("SELECT id, name FROM departments", false))).expect("select");
    assert_eq!(sel.rows.len(), 1);
    assert_eq!(sel.rows[0].0[0], Value::Int(1));
    assert_eq!(sel.rows[0].0[1], Value::Text("Eng".into()));

    block_on(driver.rollback(&cid)).expect("rollback");
    let after_rb = block_on(driver.execute_query(&cid, req("SELECT COUNT(*) FROM departments", false))).expect("count");
    assert_eq!(after_rb.rows[0].0[0], Value::Int(0));

    block_on(driver.execute_query(&cid, req("INSERT INTO departments (id, name) VALUES (1, 'Eng')", true))).expect("insert2");
    block_on(driver.commit(&cid)).expect("commit");
    let after_cm = block_on(driver.execute_query(&cid, req("SELECT COUNT(*) FROM departments", false))).expect("count2");
    assert_eq!(after_cm.rows[0].0[0], Value::Int(1));

    block_on(driver.disconnect(&cid)).expect("disconnect");
}

#[test]
fn generated_columns_and_composite_pk_nullability() {
    let driver = SqliteDriver::new();
    let sum = block_on(driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: false }, None)).unwrap();
    let cid = &sum.id;

    block_on(driver.execute_query(cid, req(
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            price REAL NOT NULL,
            qty INTEGER NOT NULL,
            subtotal REAL GENERATED ALWAYS AS (price * qty) VIRTUAL,
            total REAL GENERATED ALWAYS AS (price * qty * 1.1) STORED
        )",
        true,
    ))).unwrap();

    let desc = block_on(driver.describe_table(cid, "main", "items")).unwrap();
    let names: Vec<&str> = desc.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["id", "price", "qty", "subtotal", "total"]);
    assert!(!desc.columns[0].nullable, "single INTEGER PRIMARY KEY must be non-nullable");
    assert!(desc.columns[0].primary_key);

    // Composite PK without NOT NULL allows NULL in SQLite rowid tables.
    block_on(driver.execute_query(cid, req(
        "CREATE TABLE comp_pk (a INTEGER, b INTEGER, c TEXT NOT NULL, PRIMARY KEY (a, b))",
        true,
    ))).unwrap();
    let cdesc = block_on(driver.describe_table(cid, "main", "comp_pk")).unwrap();
    assert!(cdesc.columns[0].primary_key && cdesc.columns[0].nullable, "composite PK col a without NOT NULL must be nullable");
    assert!(cdesc.columns[1].primary_key && cdesc.columns[1].nullable, "composite PK col b without NOT NULL must be nullable");
    assert!(!cdesc.columns[2].primary_key && !cdesc.columns[2].nullable);

    // Composite PK with explicit NOT NULL is non-nullable.
    block_on(driver.execute_query(cid, req(
        "CREATE TABLE comp_pk_nn (a INTEGER NOT NULL, b INTEGER NOT NULL, PRIMARY KEY (a, b))",
        true,
    ))).unwrap();
    let nndesc = block_on(driver.describe_table(cid, "main", "comp_pk_nn")).unwrap();
    assert!(!nndesc.columns[0].nullable && !nndesc.columns[1].nullable);

    block_on(driver.disconnect(cid)).unwrap();
}

#[test]
fn fts5_shadow_tables_view_triggers_object_ddl_and_export_auto() {
    let driver = SqliteDriver::new();
    let sum = block_on(driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: false }, None)).unwrap();
    let cid = &sum.id;

    for sql in [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE INDEX idx_notes_body ON notes(body)",
        "CREATE VIRTUAL TABLE docs USING fts5(title, body)",
        "CREATE VIEW notes_v AS SELECT id, body FROM notes",
        "CREATE TRIGGER trg_notes_v_ins INSTEAD OF INSERT ON notes_v BEGIN INSERT INTO notes(body) VALUES (NEW.body); END",
    ] {
        block_on(driver.execute_query(cid, req(sql, true))).expect(sql);
    }

    // FTS5 shadow tables (docs_data, docs_idx, docs_content, docs_docsize, docs_config) must be filtered out.
    let tables = block_on(driver.list_tables(cid, "main")).unwrap();
    let table_names: Vec<&str> = tables.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(table_names, vec!["docs", "notes"]);

    let objects = block_on(driver.list_objects(cid, "main")).unwrap();
    let obj_names: Vec<&str> = objects.iter().map(|o| o.name.as_str()).collect();
    assert!(obj_names.contains(&"docs"));
    assert!(obj_names.contains(&"notes"));
    assert!(!obj_names.iter().any(|n| n.starts_with("docs_")), "shadow tables leaked into list_objects: {obj_names:?}");

    // Virtual table hidden columns (hidden == 1) must be excluded from describe_table.
    let fts_desc = block_on(driver.describe_table(cid, "main", "docs")).unwrap();
    let fts_cols: Vec<&str> = fts_desc.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(fts_cols, vec!["title", "body"]);

    // View details include INSTEAD OF triggers.
    let vdet = block_on(driver.describe_details(cid, "main", "notes_v")).unwrap();
    assert!(vdet.view_query.as_deref().unwrap_or("").contains("CREATE VIEW"));
    assert_eq!(vdet.triggers.len(), 1);
    assert_eq!(vdet.triggers[0].name, "trg_notes_v_ins");
    assert_eq!(vdet.triggers[0].timing, "INSTEAD OF");
    assert_eq!(vdet.triggers[0].event, "INSERT");

    // Missing table/view in describe_details returns a clear "not found" error.
    let miss_det = block_on(driver.describe_details(cid, "main", "no_such_table")).unwrap_err();
    match miss_det {
        DatabaseError::Query { message, .. } => assert!(message.contains("not found"), "unexpected msg: {message}"),
        other => panic!("expected Query not found error, got {other:?}"),
    }

    // object_ddl supports triggers, views (with triggers), and clean missing-object error.
    let trig_ddl = block_on(driver.object_ddl(cid, "main", "trg_notes_v_ins")).unwrap();
    assert!(trig_ddl.contains("CREATE TRIGGER trg_notes_v_ins"));
    let view_ddl = block_on(driver.object_ddl(cid, "main", "notes_v")).unwrap();
    assert!(view_ddl.contains("CREATE VIEW notes_v"));
    assert!(view_ddl.contains("CREATE TRIGGER trg_notes_v_ins"));
    let miss_ddl = block_on(driver.object_ddl(cid, "main", "ghost")).unwrap_err();
    match miss_ddl {
        DatabaseError::Query { message, .. } => assert_eq!(message, "main.ghost 不存在"),
        other => panic!("expected Query error, got {other:?}"),
    }

    // export_ddl handles kind == "AUTO" for tables (including indexes), views, and triggers.
    let exp_tbl = block_on(driver.export_ddl(cid, "main", "AUTO", "notes")).unwrap();
    assert!(exp_tbl.ddl.contains("CREATE TABLE notes"));
    assert!(exp_tbl.ddl.contains("idx_notes_body"));
    let exp_view = block_on(driver.export_ddl(cid, "main", "AUTO", "notes_v")).unwrap();
    assert!(exp_view.ddl.contains("CREATE VIEW notes_v"));
    let exp_trig = block_on(driver.export_ddl(cid, "main", "AUTO", "trg_notes_v_ins")).unwrap();
    assert!(exp_trig.ddl.contains("CREATE TRIGGER trg_notes_v_ins"));
    let miss_exp = block_on(driver.export_ddl(cid, "main", "AUTO", "ghost")).unwrap_err();
    match miss_exp {
        DatabaseError::Query { message, .. } => assert_eq!(message, "main.ghost 不存在"),
        other => panic!("expected Query error, got {other:?}"),
    }

    block_on(driver.disconnect(cid)).unwrap();
}

#[test]
fn stale_rows_affected_reset_after_ddl_pragma_and_vacuum() {
    let driver = SqliteDriver::new();
    let sum = block_on(driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: false }, None)).unwrap();
    let cid = &sum.id;

    block_on(driver.execute_query(cid, req("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", true))).unwrap();
    let ins = block_on(driver.execute_query(cid, req("INSERT INTO t VALUES (1, 'a'), (2, 'b')", true))).unwrap();
    assert_eq!(ins.rows_affected, Some(2));

    // DDL, PRAGMA, and VACUUM after an INSERT must report 0 rows affected, NOT stale 2.
    let ddl = block_on(driver.execute_query(cid, req("CREATE TABLE t2 (x INT)", true))).unwrap();
    assert_eq!(ddl.rows_affected, Some(0), "DDL reported stale rows_affected");

    let prag = block_on(driver.execute_query(cid, req("PRAGMA user_version = 7", true))).unwrap();
    assert_eq!(prag.rows_affected, Some(0), "PRAGMA reported stale rows_affected");

    let jm = block_on(driver.execute_query(cid, req("PRAGMA journal_mode = MEMORY", true))).unwrap();
    assert_eq!(jm.rows_affected, Some(0), "row-returning write PRAGMA reported stale rows_affected");

    let vac = block_on(driver.execute_query(cid, req("VACUUM", true))).unwrap();
    assert_eq!(vac.rows_affected, Some(0), "VACUUM reported stale rows_affected");

    let drop_res = block_on(driver.execute_query(cid, req("DROP TABLE t2", true))).unwrap();
    assert_eq!(drop_res.rows_affected, Some(0), "DROP TABLE reported stale rows_affected");

    let del = block_on(driver.execute_query(cid, req("DELETE FROM t", true))).unwrap();
    assert_eq!(del.rows_affected, Some(2));

    block_on(driver.disconnect(cid)).unwrap();
}

#[test]
fn path_trimming_corrupt_file_rejection_and_no_stray_test_files() {
    let driver = SqliteDriver::new();
    let pid = std::process::id();

    // Whitespace-padded :memory: works for both test_connection and connect.
    let mem_cfg = ConnectionConfig::Sqlite { path: PathBuf::from(" :memory: "), read_only: false };
    assert!(block_on(driver.test_connection(mem_cfg.clone(), None)).is_ok());
    let mem = block_on(driver.connect(mem_cfg, None)).unwrap();
    block_on(driver.disconnect(&mem.id)).unwrap();

    // Corrupt / non-SQLite file must fail immediately on both connect and test_connection.
    let corrupt_path = std::env::temp_dir().join(format!("docklet_corrupt_{pid}.db"));
    std::fs::write(&corrupt_path, b"this is definitely not a sqlite database file\n").unwrap();
    for ro in [false, true] {
        let cfg = ConnectionConfig::Sqlite { path: corrupt_path.clone(), read_only: ro };
        assert!(
            matches!(block_on(driver.test_connection(cfg.clone(), None)), Err(DatabaseError::ConnectionFailed { .. })),
            "test_connection (ro={ro}) must reject corrupt file"
        );
        assert!(
            matches!(block_on(driver.connect(cfg, None)), Err(DatabaseError::ConnectionFailed { .. })),
            "connect (ro={ro}) must reject corrupt file"
        );
    }
    let _ = std::fs::remove_file(&corrupt_path);

    // test_connection on a non-existent path must NOT leave a stray 0-byte file behind.
    let missing_path = std::env::temp_dir().join(format!("docklet_stray_check_{pid}.db"));
    let _ = std::fs::remove_file(&missing_path);
    let test_rw = block_on(driver.test_connection(
        ConnectionConfig::Sqlite { path: missing_path.clone(), read_only: false },
        None,
    ));
    assert!(test_rw.is_ok(), "rw test_connection with writable parent should succeed: {test_rw:?}");
    assert!(!missing_path.exists(), "test_connection left a stray file on disk!");

    let test_ro = block_on(driver.test_connection(
        ConnectionConfig::Sqlite { path: missing_path.clone(), read_only: true },
        None,
    ));
    assert!(matches!(test_ro, Err(DatabaseError::ConnectionFailed { .. })));
    assert!(!missing_path.exists(), "ro test_connection left a stray file on disk!");

    // Non-existent parent directory must fail cleanly without creating anything.
    let bad_parent = std::env::temp_dir().join(format!("docklet_no_such_dir_{pid}")).join("app.db");
    assert!(matches!(
        block_on(driver.test_connection(ConnectionConfig::Sqlite { path: bad_parent, read_only: false }, None)),
        Err(DatabaseError::ConnectionFailed { .. })
    ));

    // Existing valid DB works with test_connection (with padded whitespace too).
    let valid_path = std::env::temp_dir().join(format!("docklet_valid_{pid}.db"));
    let _ = std::fs::remove_file(&valid_path);
    let c = block_on(driver.connect(ConnectionConfig::Sqlite { path: valid_path.clone(), read_only: false }, None)).unwrap();
    block_on(driver.execute_query(&c.id, req("CREATE TABLE ok (id INT)", true))).unwrap();
    block_on(driver.disconnect(&c.id)).unwrap();

    let padded = PathBuf::from(format!(" {} ", valid_path.display()));
    let summary = block_on(driver.test_connection(ConnectionConfig::Sqlite { path: padded, read_only: true }, None)).unwrap();
    assert!(summary.server_version.as_deref().unwrap_or("").starts_with("SQLite "));
    let _ = std::fs::remove_file(&valid_path);
}

#[test]
fn multi_statement_execution_and_blank_sql() {
    let driver = SqliteDriver::new();
    let sum = block_on(driver.connect(ConnectionConfig::Sqlite { path: PathBuf::from(":memory:"), read_only: false }, None)).unwrap();
    let cid = &sum.id;

    // Blank and comment-only SQL return empty result rather than MutationNotConfirmed.
    for blank in ["", "   \n\t ", "-- just a comment", "/* block comment */", " ; ; -- tail"] {
        let res = block_on(driver.execute_query(cid, req(blank, false))).expect(blank);
        assert!(res.rows.is_empty() && res.columns.is_empty());
        assert_eq!(res.rows_affected, None);
    }

    // Multi-statement with allow_mutation == false is still rejected.
    assert!(matches!(
        block_on(driver.execute_query(cid, req("SELECT 1; SELECT 2", false))),
        Err(DatabaseError::MutationNotConfirmed)
    ));

    // Multi-statement script containing DDL, trigger with internal semicolons & CASE..END, DML, and final SELECT.
    let script = "\
        CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INT);\n\
        CREATE TABLE audit (msg TEXT);\n\
        CREATE TRIGGER trg_orders_ins AFTER INSERT ON orders\n\
        BEGIN\n\
          INSERT INTO audit(msg) VALUES (CASE WHEN NEW.amount > 10 THEN 'big;deal' ELSE 'small' END);\n\
          INSERT INTO audit(msg) VALUES ('done');\n\
        END;\n\
        INSERT INTO orders VALUES (1, 50);\n\
        SELECT msg FROM audit ORDER BY rowid;";
    let res = block_on(driver.execute_query(cid, req(script, true))).expect("multi-stmt script");
    assert_eq!(res.rows.len(), 2);
    assert_eq!(res.rows[0].0[0], Value::Text("big;deal".into()));
    assert_eq!(res.rows[1].0[0], Value::Text("done".into()));

    // Multi-statement ending in DML returns the last statement's rows_affected.
    let dml = block_on(driver.execute_query(
        cid,
        req("INSERT INTO orders VALUES (2, 5); INSERT INTO orders VALUES (3, 7); UPDATE orders SET amount = amount + 1 WHERE id >= 2;", true),
    )).unwrap();
    assert_eq!(dml.rows_affected, Some(2));

    // Multi-statement in manual commit mode can be rolled back atomically (including trigger side-effects).
    block_on(driver.set_auto_commit(cid, false)).unwrap();
    let tx_res = block_on(driver.execute_query(
        cid,
        req("INSERT INTO orders VALUES (4, 1); INSERT INTO orders VALUES (5, 2);", true),
    )).unwrap();
    assert!(tx_res.in_transaction);
    // Last INSERT adds 1 order row + 2 audit rows via trg_orders_ins = 3 total changes.
    assert_eq!(tx_res.rows_affected, Some(3));
    block_on(driver.rollback(cid)).unwrap();
    let cnt = block_on(driver.execute_query(cid, req("SELECT COUNT(*) FROM orders", false))).unwrap();
    assert_eq!(cnt.rows[0].0[0], Value::Int(3));
    let audit_cnt = block_on(driver.execute_query(cid, req("SELECT COUNT(*) FROM audit", false))).unwrap();
    assert_eq!(audit_cnt.rows[0].0[0], Value::Int(6));

    block_on(driver.disconnect(cid)).unwrap();
}
