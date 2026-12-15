//! SQLite 3 driver for Docklet, backed by bundled `rusqlite`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use docklet_driver_api::{
    ColumnInfo, ConnectionConfig, ConnectionId, ConnectionSummary, ConstraintInfo, ConstraintKind,
    DatabaseDriver, DatabaseError, DatabaseKind, ExportedDdl, ForeignKeyTarget, IndexColumn,
    IndexInfo, ObjectKind, QueryColumn, QueryId, QueryRequest, QueryResult, QueryRow,
    ReferencingKey, SchemaInfo, SchemaObject, Secret, TableDescription, TableDetails, TableInfo,
    TableStats, TriggerInfo, Value,
};
use rusqlite::{types::ValueRef, Connection, InterruptHandle, OpenFlags, OptionalExtension, Params, Row};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> { m.lock().unwrap_or_else(|e| e.into_inner()) }

enum SqliteTarget {
    Memory,
    File(PathBuf),
}

fn resolve_target(path: &Path) -> Result<SqliteTarget, DatabaseError> {
    let Some(s) = path.to_str() else {
        if path.as_os_str().is_empty() {
            return Err(DatabaseError::InvalidConfig { message: "database path is required".into() });
        }
        return Ok(SqliteTarget::File(path.to_path_buf()));
    };
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(DatabaseError::InvalidConfig { message: "database path is required".into() });
    }
    if trimmed == ":memory:" {
        return Ok(SqliteTarget::Memory);
    }
    if let Some(rest) = trimmed.strip_prefix("~/").or_else(|| trimmed.strip_prefix("~\\")) {
        let home = std::env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .or_else(|| std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()))
            .ok_or_else(|| DatabaseError::InvalidConfig {
                message: "cannot expand '~' in path: HOME/USERPROFILE is not set".into(),
            })?;
        return Ok(SqliteTarget::File(PathBuf::from(home).join(rest)));
    }
    Ok(SqliteTarget::File(PathBuf::from(trimmed)))
}

struct Session {
    conn: Mutex<Connection>,
    interrupt: InterruptHandle,
    read_only: bool,
    auto_commit: AtomicBool,
    /// Active executing query + queued/active queries marked cancelled.
    active: Mutex<(Option<QueryId>, HashSet<QueryId>)>,
}

impl Session {
    fn open_target(target: &SqliteTarget, read_only: bool, create_if_missing: bool) -> Result<Self, DatabaseError> {
        let conn = match target {
            SqliteTarget::Memory => Connection::open_in_memory(),
            SqliteTarget::File(path) => {
                let flags = if read_only {
                    OpenFlags::SQLITE_OPEN_READ_ONLY
                } else if create_if_missing {
                    OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
                } else {
                    OpenFlags::SQLITE_OPEN_READ_WRITE
                };
                Connection::open_with_flags(path, flags)
            }
        }
        .map_err(|e| DatabaseError::ConnectionFailed { message: e.to_string() })?;
        let _ = conn.busy_timeout(Duration::from_secs(5));
        let _ = conn.execute_batch("PRAGMA foreign_keys = ON;");
        if read_only {
            conn.execute_batch("PRAGMA query_only = ON;")
                .map_err(|e| DatabaseError::ConnectionFailed { message: e.to_string() })?;
        }
        // Force SQLite to read the database header so corrupt/non-SQLite files fail immediately.
        conn.query_row("SELECT 1 FROM sqlite_master LIMIT 1", [], |_| Ok(()))
            .optional()
            .map_err(|e| DatabaseError::ConnectionFailed { message: e.to_string() })?;
        let interrupt = conn.get_interrupt_handle();
        Ok(Self { conn: Mutex::new(conn), interrupt, read_only, auto_commit: AtomicBool::new(true), active: Mutex::new((None, HashSet::new())) })
    }

    fn open(path: &Path, read_only: bool) -> Result<Self, DatabaseError> {
        let target = resolve_target(path)?;
        Self::open_target(&target, read_only, true)
    }

    fn server_version(&self) -> Option<String> {
        let ver: String = self.conn.lock().ok()?.query_row("SELECT sqlite_version()", [], |r| r.get(0)).ok()?;
        Some(format!("SQLite {ver}"))
    }

    fn end_tx(conn: &Connection, commit: bool) -> Result<(), DatabaseError> {
        if conn.is_autocommit() { return Ok(()); }
        match conn.execute_batch(if commit { "COMMIT" } else { "ROLLBACK" }) {
            Ok(()) => Ok(()),
            Err(e) if e.to_string().contains("no transaction is active") => Ok(()),
            Err(e) => Err(query_error(e)),
        }
    }
}

pub struct SqliteDriver {
    sessions: Mutex<HashMap<ConnectionId, Arc<Session>>>,
    running: Mutex<HashMap<(ConnectionId, QueryId), Arc<Session>>>,
    next: AtomicU64,
}

impl Default for SqliteDriver { fn default() -> Self { Self::new() } }

impl SqliteDriver {
    pub fn new() -> Self {
        Self { sessions: Mutex::default(), running: Mutex::default(), next: AtomicU64::new(1) }
    }

    fn session(&self, id: &ConnectionId) -> Result<Arc<Session>, DatabaseError> {
        lock(&self.sessions).get(id).cloned().ok_or_else(|| DatabaseError::UnknownConnection { connection: id.clone() })
    }

    fn with_conn<T>(&self, id: &ConnectionId, f: impl FnOnce(&Connection) -> Result<T, DatabaseError>) -> Result<T, DatabaseError> {
        let session = self.session(id)?;
        let conn = lock(&session.conn);
        f(&conn)
    }
}

fn open_sqlite(config: ConnectionConfig) -> Result<Session, DatabaseError> {
    match config {
        ConnectionConfig::Sqlite { path, read_only } => Session::open(&path, read_only),
        other => Err(DatabaseError::InvalidConfig { message: format!("expected a Sqlite config, got {:?}", other.kind()) }),
    }
}

fn quote_ident(name: &str) -> String { format!("\"{}\"", name.replace('"', "\"\"")) }

fn query_error(err: rusqlite::Error) -> DatabaseError {
    let sql_state = match &err {
        rusqlite::Error::SqliteFailure(c, _) => Some(format!("SQLITE_{:?}", c.code)),
        _ => None,
    };
    DatabaseError::Query { message: err.to_string(), sql_state }
}

fn map_cancel_or_query(err: rusqlite::Error, qid: &QueryId) -> DatabaseError {
    if matches!(&err, rusqlite::Error::SqliteFailure(c, _) if c.code == rusqlite::ErrorCode::OperationInterrupted) {
        DatabaseError::Cancelled { query: qid.clone() }
    } else {
        query_error(err)
    }
}

fn query_vec<T, P: Params>(conn: &Connection, sql: &str, params: P, f: impl FnMut(&Row<'_>) -> rusqlite::Result<T>) -> Result<Vec<T>, DatabaseError> {
    let mut stmt = conn.prepare(sql).map_err(query_error)?;
    stmt.query_map(params, f).map_err(query_error)?.collect::<Result<_, _>>().map_err(query_error)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tok<'a> {
    Word(&'a str),
    Quoted,
    Dot,
    Eq,
    LParen,
    RParen,
    Semi,
    Other,
}

#[derive(Debug, Clone, Copy)]
struct SpannedTok<'a> {
    tok: Tok<'a>,
    start: usize,
    end: usize,
}

fn is_ident_start(b: u8) -> bool { b.is_ascii_alphabetic() || b == b'_' || b >= 0x80 }
fn is_ident_cont(b: u8) -> bool { b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80 }

/// Tokenizes SQLite SQL outside comments while keeping single/double/backtick/`[bracket]` literals intact.
fn tokenize(s: &str) -> Vec<SpannedTok<'_>> {
    let (b, len) = (s.as_bytes(), s.len());
    let (mut i, mut out) = (0, Vec::new());
    while i < len {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'-' && i + 1 < len && b[i + 1] == b'-' {
            while i < len && b[i] != b'\n' { i += 1; }
        } else if c == b'/' && i + 1 < len && b[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(b[i] == b'*' && b[i + 1] == b'/') { i += 1; }
            i = (i + 2).min(len);
        } else if matches!(c, b'\'' | b'"' | b'`') {
            let start = i;
            i += 1;
            while i < len {
                if b[i] == c {
                    if i + 1 < len && b[i + 1] == c { i += 2; }
                    else { i += 1; break; }
                } else {
                    i += 1;
                }
            }
            out.push(SpannedTok { tok: Tok::Quoted, start, end: i });
        } else if c == b'[' {
            // SQLite [bracket] quoted identifier terminates at the first `]`.
            let start = i;
            i += 1;
            while i < len {
                if b[i] == b']' { i += 1; break; }
                i += 1;
            }
            out.push(SpannedTok { tok: Tok::Quoted, start, end: i });
        } else if c == b'.' {
            out.push(SpannedTok { tok: Tok::Dot, start: i, end: i + 1 });
            i += 1;
        } else if c == b'=' {
            out.push(SpannedTok { tok: Tok::Eq, start: i, end: i + 1 });
            i += 1;
        } else if c == b'(' {
            out.push(SpannedTok { tok: Tok::LParen, start: i, end: i + 1 });
            i += 1;
        } else if c == b')' {
            out.push(SpannedTok { tok: Tok::RParen, start: i, end: i + 1 });
            i += 1;
        } else if c == b';' {
            out.push(SpannedTok { tok: Tok::Semi, start: i, end: i + 1 });
            i += 1;
        } else if is_ident_start(c) {
            let start = i;
            i += 1;
            while i < len && is_ident_cont(b[i]) { i += 1; }
            out.push(SpannedTok { tok: Tok::Word(&s[start..i]), start, end: i });
        } else if c.is_ascii_digit() {
            let start = i;
            i += 1;
            while i < len && (b[i].is_ascii_alphanumeric() || b[i] == b'_') { i += 1; }
            out.push(SpannedTok { tok: Tok::Other, start, end: i });
        } else {
            let start = i;
            i += 1;
            out.push(SpannedTok { tok: Tok::Other, start, end: i });
        }
    }
    out
}

/// Returns tokens for a single statement (stripping trailing `;`), or `None` if multiple statements exist.
fn single_stmt_tokens(sql: &str) -> Option<Vec<Tok<'_>>> {
    let s = sql.strip_prefix('\u{FEFF}').unwrap_or(sql);
    let mut out = Vec::new();
    let mut saw_semi = false;
    for st in tokenize(s) {
        if st.tok == Tok::Semi {
            saw_semi = true;
        } else {
            if saw_semi { return None; }
            out.push(st.tok);
        }
    }
    Some(out)
}

/// Splits a SQLite SQL script into individual non-empty statements, respecting quotes,
/// `[bracket]` identifiers, comments, and `CREATE [TEMP|TEMPORARY] TRIGGER ... BEGIN ... END` blocks.
pub fn split_statements(sql: &str) -> Vec<&str> {
    let s = sql.strip_prefix('\u{FEFF}').unwrap_or(sql);
    let toks = tokenize(s);
    let mut stmts = Vec::new();
    let mut stmt_start = 0usize;
    let mut has_code = false;
    let mut head_idx = 0usize;
    let mut saw_create = false;
    let mut is_trigger = false;
    let mut saw_on = false;
    let mut in_trigger_body = false;
    let mut case_depth = 0usize;

    for st in &toks {
        match st.tok {
            Tok::Semi if !in_trigger_body => {
                if has_code {
                    let slice = s[stmt_start..st.start].trim();
                    if !slice.is_empty() { stmts.push(slice); }
                }
                stmt_start = st.end;
                has_code = false;
                head_idx = 0;
                saw_create = false;
                is_trigger = false;
                saw_on = false;
                in_trigger_body = false;
                case_depth = 0;
            }
            Tok::Semi => {
                has_code = true;
            }
            Tok::Word(w) => {
                has_code = true;
                if head_idx == 0 {
                    saw_create = w.eq_ignore_ascii_case("CREATE");
                } else if saw_create && !is_trigger {
                    if head_idx == 1 && (w.eq_ignore_ascii_case("TEMP") || w.eq_ignore_ascii_case("TEMPORARY")) {
                        // Expect TRIGGER at head_idx == 2.
                    } else if (head_idx == 1 || head_idx == 2) && w.eq_ignore_ascii_case("TRIGGER") {
                        is_trigger = true;
                    } else {
                        saw_create = false;
                    }
                }
                head_idx += 1;

                if is_trigger {
                    if !in_trigger_body {
                        if w.eq_ignore_ascii_case("CASE") {
                            case_depth += 1;
                        } else if w.eq_ignore_ascii_case("END") && case_depth > 0 {
                            case_depth -= 1;
                        } else if w.eq_ignore_ascii_case("ON") && case_depth == 0 {
                            saw_on = true;
                        } else if w.eq_ignore_ascii_case("BEGIN") && saw_on && case_depth == 0 {
                            in_trigger_body = true;
                        }
                    } else if w.eq_ignore_ascii_case("CASE") {
                        case_depth += 1;
                    } else if w.eq_ignore_ascii_case("END") {
                        if case_depth > 0 {
                            case_depth -= 1;
                        } else {
                            in_trigger_body = false;
                        }
                    }
                }
            }
            _ => {
                has_code = true;
                if head_idx == 0 { head_idx = 1; }
            }
        }
    }

    if has_code {
        let slice = s[stmt_start..].trim();
        if !slice.is_empty() { stmts.push(slice); }
    }
    stmts
}

const READ_PRAGMAS: &[&str] = &[
    "TABLE_INFO", "TABLE_XINFO", "TABLE_LIST", "INDEX_LIST", "INDEX_INFO", "INDEX_XINFO",
    "FOREIGN_KEY_LIST", "FOREIGN_KEY_CHECK", "DATABASE_LIST", "COLLATION_LIST", "FUNCTION_LIST",
    "MODULE_LIST", "PRAGMA_LIST", "COMPILE_OPTIONS", "INTEGRITY_CHECK", "QUICK_CHECK", "STATS",
    "PAGE_COUNT", "PAGE_SIZE", "FREELIST_COUNT", "SCHEMA_VERSION", "USER_VERSION", "APPLICATION_ID",
    "DATA_VERSION", "ENCODING", "JOURNAL_MODE", "SYNCHRONOUS", "FOREIGN_KEYS", "BUSY_TIMEOUT",
    "CACHE_SIZE", "TEMP_STORE", "QUERY_ONLY",
];

const INSPECT_PRAGMAS: &[&str] = &[
    "TABLE_INFO", "TABLE_XINFO", "TABLE_LIST", "INDEX_LIST", "INDEX_INFO",
    "INDEX_XINFO", "FOREIGN_KEY_LIST", "FOREIGN_KEY_CHECK", "INTEGRITY_CHECK", "QUICK_CHECK",
];

fn is_read_pragma(toks: &[Tok<'_>]) -> bool {
    if toks.iter().any(|t| matches!(t, Tok::Eq)) {
        return false;
    }
    if let Some(lparen_pos) = toks.iter().position(|t| matches!(t, Tok::LParen)) {
        // Parenthesized argument: PRAGMA name(...) or PRAGMA schema.name(...).
        // Only the pragma name BEFORE `(` is checked, preventing `PRAGMA user_version(table_info)` bypasses.
        let name = match &toks[..lparen_pos] {
            [Tok::Word(_), Tok::Word(n)] => *n,
            [Tok::Word(_), Tok::Word(_) | Tok::Quoted, Tok::Dot, Tok::Word(n)] => *n,
            _ => return false,
        };
        if !INSPECT_PRAGMAS.iter().any(|p| name.eq_ignore_ascii_case(p)) {
            return false;
        }
        if toks.last() != Some(&Tok::RParen) {
            return false;
        }
        let mut depth = 0usize;
        for (idx, t) in toks[lparen_pos..].iter().enumerate() {
            match t {
                Tok::LParen => depth += 1,
                Tok::RParen => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return lparen_pos + idx + 1 == toks.len();
                    }
                }
                _ => {}
            }
        }
        false
    } else {
        let name = match toks {
            [Tok::Word(_), Tok::Word(n)] => *n,
            [Tok::Word(_), Tok::Word(_) | Tok::Quoted, Tok::Dot, Tok::Word(n)] => *n,
            _ => return false,
        };
        READ_PRAGMAS.iter().any(|p| name.eq_ignore_ascii_case(p))
    }
}

/// Blocks writable CTEs, `PRAGMA x = v` / `PRAGMA x(v)` writes, `VACUUM`, `EXPLAIN <write>`, and multi-stmt `;`.
pub fn is_read_sql(sql: &str) -> bool {
    let Some(toks) = single_stmt_tokens(sql) else { return false; };
    let Some(Tok::Word(first)) = toks.first() else { return false; };
    let is_write_word = |t: &Tok<'_>| match t {
        Tok::Word(w) => matches!(
            w.to_ascii_uppercase().as_str(),
            "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "CREATE" | "ALTER"
                | "DROP" | "VACUUM" | "ATTACH" | "DETACH" | "PRAGMA"
        ),
        _ => false,
    };
    match first.to_ascii_uppercase().as_str() {
        "SELECT" | "VALUES" => true,
        "WITH" => !toks[1..].iter().any(is_write_word),
        "EXPLAIN" => {
            let rest = match toks.get(1..3) {
                Some([Tok::Word(a), Tok::Word(b)])
                    if a.eq_ignore_ascii_case("QUERY") && b.eq_ignore_ascii_case("PLAN") =>
                {
                    &toks[3..]
                }
                _ => &toks[1..],
            };
            matches!(
                rest.first(),
                Some(Tok::Word(w))
                    if w.eq_ignore_ascii_case("SELECT")
                        || w.eq_ignore_ascii_case("VALUES")
                        || w.eq_ignore_ascii_case("WITH")
            ) && !rest.iter().any(is_write_word)
        }
        "PRAGMA" => is_read_pragma(&toks),
        _ => false,
    }
}

pub fn transaction_control(sql: &str) -> Option<&'static str> {
    let toks = single_stmt_tokens(sql)?;
    match toks.as_slice() {
        [Tok::Word(w)] if w.eq_ignore_ascii_case("COMMIT") || w.eq_ignore_ascii_case("END") => Some("commit"),
        [Tok::Word(w), Tok::Word(t)]
            if (w.eq_ignore_ascii_case("COMMIT") || w.eq_ignore_ascii_case("END"))
                && t.eq_ignore_ascii_case("TRANSACTION") => Some("commit"),
        [Tok::Word(w)] if w.eq_ignore_ascii_case("ROLLBACK") => Some("rollback"),
        [Tok::Word(w), Tok::Word(t)]
            if w.eq_ignore_ascii_case("ROLLBACK") && t.eq_ignore_ascii_case("TRANSACTION") => Some("rollback"),
        _ => None,
    }
}

/// Recognizes deferred read-safe `BEGIN [DEFERRED] [TRANSACTION]` (excludes `IMMEDIATE` / `EXCLUSIVE`).
fn is_deferred_begin(sql: &str) -> bool {
    let Some(toks) = single_stmt_tokens(sql) else { return false; };
    match toks.as_slice() {
        [Tok::Word(b)] if b.eq_ignore_ascii_case("BEGIN") => true,
        [Tok::Word(b), Tok::Word(m)]
            if b.eq_ignore_ascii_case("BEGIN")
                && (m.eq_ignore_ascii_case("DEFERRED") || m.eq_ignore_ascii_case("TRANSACTION")) => true,
        [Tok::Word(b), Tok::Word(d), Tok::Word(t)]
            if b.eq_ignore_ascii_case("BEGIN")
                && d.eq_ignore_ascii_case("DEFERRED")
                && t.eq_ignore_ascii_case("TRANSACTION") => true,
        _ => false,
    }
}

fn cannot_wrap_in_tx(sql: &str) -> bool {
    matches!(
        single_stmt_tokens(sql).and_then(|t| t.into_iter().next()),
        Some(Tok::Word(w))
            if w.eq_ignore_ascii_case("VACUUM")
                || w.eq_ignore_ascii_case("PRAGMA")
                || w.eq_ignore_ascii_case("ATTACH")
                || w.eq_ignore_ascii_case("DETACH")
                || w.eq_ignore_ascii_case("BEGIN")
    )
}

fn value_from_ref(v: ValueRef<'_>) -> Value {
    match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Int(i),
        ValueRef::Real(f) if f.is_finite() => Value::Float(f),
        ValueRef::Real(f) => Value::Text(if f.is_nan() { "NaN" } else if f.is_sign_positive() { "Infinity" } else { "-Infinity" }.into()),
        ValueRef::Text(b) => Value::Text(String::from_utf8_lossy(b).into_owned()),
        ValueRef::Blob(b) => Value::Bytes(b.to_vec()),
    }
}

fn master_table(schema: &str) -> String {
    if schema.is_empty() || schema.eq_ignore_ascii_case("main") { "sqlite_master".into() }
    else if schema.eq_ignore_ascii_case("temp") { "sqlite_temp_master".into() }
    else { format!("{}.sqlite_master", quote_ident(schema)) }
}

fn schema_prefix(schema: &str) -> String {
    if schema.is_empty() { String::new() } else { format!("{}.", quote_ident(schema)) }
}

/// Appends `;`, placing it on a new line if the last line contains an unquoted `--` comment.
pub fn format_ddl_stmt(raw: &str) -> String {
    let s = raw.trim().trim_end_matches(';').trim_end();
    let last = s.rsplit('\n').next().unwrap_or(s).as_bytes();
    let (mut i, mut quote, mut has_comment) = (0, 0u8, false);
    while i < last.len() {
        let c = last[i];
        if quote == b']' {
            if c == b']' { quote = 0; }
        } else if quote != 0 {
            if c == quote { if i + 1 < last.len() && last[i + 1] == quote { i += 1; } else { quote = 0; } }
        } else if matches!(c, b'\'' | b'"' | b'`') {
            quote = c;
        } else if c == b'[' {
            quote = b']';
        } else if c == b'-' && i + 1 < last.len() && last[i + 1] == b'-' {
            has_comment = true;
            break;
        }
        i += 1;
    }
    if has_comment { format!("{s}\n;") } else { format!("{s};") }
}

fn read_table_columns_with_pk(conn: &Connection, schema: &str, table: &str) -> Result<(Vec<ColumnInfo>, Vec<String>), DatabaseError> {
    let sql = format!("PRAGMA {}table_xinfo({})", schema_prefix(schema), quote_ident(table));
    let raw = query_vec(conn, &sql, [], |r| {
        Ok((
            r.get::<_, String>(1)?,
            r.get::<_, String>(2).unwrap_or_default(),
            r.get::<_, i64>(3).unwrap_or(0),
            r.get::<_, Option<String>>(4).unwrap_or(None),
            r.get::<_, i64>(5).unwrap_or(0),
            r.get::<_, i64>(6).unwrap_or(0),
        ))
    })?;
    // hidden: 0=normal, 1=virtual table hidden column (skip), 2=virtual generated, 3=stored generated.
    let visible: Vec<_> = raw.into_iter().filter(|(_, _, _, _, _, hidden)| *hidden != 1).collect();
    let pk_count = visible.iter().filter(|(_, _, _, _, pk, _)| *pk > 0).count();
    let (mut cols, mut pks) = (Vec::with_capacity(visible.len()), Vec::new());
    for (name, data_type, notnull, default_value, pk, _hidden) in visible {
        if pk > 0 { pks.push((pk, name.clone())); }
        let is_int_pk = pk_count == 1 && pk == 1 && data_type.eq_ignore_ascii_case("INTEGER");
        cols.push(ColumnInfo {
            name,
            data_type: if data_type.is_empty() { "ANY".into() } else { data_type },
            nullable: notnull == 0 && !is_int_pk,
            primary_key: pk > 0,
            default_value,
            comment: None,
        });
    }
    pks.sort_by_key(|(ord, _)| *ord);
    Ok((cols, pks.into_iter().map(|(_, n)| n).collect()))
}

fn list_foreign_keys(conn: &Connection, schema: &str, table: &str) -> Result<Vec<(i64, String, Vec<String>, Vec<String>, String)>, DatabaseError> {
    let sql = format!("PRAGMA {}foreign_key_list({})", schema_prefix(schema), quote_ident(table));
    let rows = query_vec(conn, &sql, [], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, String>(6).unwrap_or_else(|_| "NO ACTION".into())))
    })?;
    let mut grouped: BTreeMap<i64, (String, Vec<(i64, String, Option<String>)>, String)> = BTreeMap::new();
    for (id, seq, target, from, to, on_del) in rows {
        grouped.entry(id).or_insert_with(|| (target, Vec::new(), on_del)).1.push((seq, from, to));
    }
    let mut out = Vec::with_capacity(grouped.len());
    for (id, (target, mut pairs, on_del)) in grouped {
        pairs.sort_by_key(|(s, _, _)| *s);
        let from: Vec<String> = pairs.iter().map(|(_, f, _)| f.clone()).collect();
        let mut to: Vec<String> = pairs.iter().filter_map(|(_, _, t)| t.clone()).collect();
        if to.is_empty() {
            if let Ok((_, pk_cols)) = read_table_columns_with_pk(conn, schema, &target) { to = pk_cols; }
        }
        out.push((id, target, from, to, on_del));
    }
    Ok(out)
}

fn shadow_tables(conn: &Connection, schema: &str) -> Result<HashSet<String>, DatabaseError> {
    let target_schema = if schema.is_empty() { "main" } else { schema };
    let rows = query_vec(conn, "PRAGMA table_list", [], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
    })?;
    Ok(rows
        .into_iter()
        .filter(|(s, _, ty)| s.eq_ignore_ascii_case(target_schema) && ty.eq_ignore_ascii_case("shadow"))
        .map(|(_, name, _)| name.to_ascii_lowercase())
        .collect())
}

fn list_by_kind(conn: &Connection, schema: &str, sql_type: &str, kind: ObjectKind) -> Result<Vec<TableInfo>, DatabaseError> {
    let extra = if sql_type == "table" { " AND name NOT LIKE 'sqlite_%'" } else { "" };
    let sql = format!("SELECT name FROM {} WHERE type = '{sql_type}'{extra} ORDER BY name", master_table(schema));
    let shadows = if sql_type == "table" { shadow_tables(conn, schema)? } else { HashSet::new() };
    let names = query_vec(conn, &sql, [], |r| r.get::<_, String>(0))?;
    Ok(names
        .into_iter()
        .filter(|name| !shadows.contains(&name.to_ascii_lowercase()))
        .map(|name| TableInfo { schema: schema.to_owned(), name, kind })
        .collect())
}

fn list_triggers(conn: &Connection, schema: &str, table: &str) -> Result<Vec<TriggerInfo>, DatabaseError> {
    let trig_sql = format!(
        "SELECT name, COALESCE(sql, '') FROM {} WHERE type = 'trigger' AND tbl_name = ?1 COLLATE NOCASE ORDER BY name",
        master_table(schema)
    );
    let rows = query_vec(conn, &trig_sql, [table], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1).unwrap_or_default()))
    })?;
    Ok(rows
        .into_iter()
        .map(|(name, source)| {
            let (timing, event) = parse_trigger_header(&source);
            TriggerInfo { name, timing, event, enabled: true, source }
        })
        .collect())
}

fn dependent_ddl(conn: &Connection, schema: &str, table: &str, types: &str) -> Result<Vec<String>, DatabaseError> {
    let sql = format!("SELECT sql FROM {} WHERE tbl_name = ?1 COLLATE NOCASE AND type IN ({types}) AND sql IS NOT NULL ORDER BY type, name", master_table(schema));
    Ok(query_vec(conn, &sql, [table], |r| r.get::<_, String>(0))?.into_iter().filter(|s| !s.trim().is_empty()).map(|s| format_ddl_stmt(&s)).collect())
}

pub fn parse_trigger_header(source: &str) -> (String, String) {
    let s = source.strip_prefix('\u{FEFF}').unwrap_or(source);
    let toks = tokenize(s);
    let mut i = 0;

    let is_word = |toks: &[SpannedTok<'_>], idx: usize, kw: &str| {
        matches!(toks.get(idx).map(|t| t.tok), Some(Tok::Word(w)) if w.eq_ignore_ascii_case(kw))
    };
    let is_ident = |toks: &[SpannedTok<'_>], idx: usize| {
        matches!(toks.get(idx).map(|t| t.tok), Some(Tok::Word(_) | Tok::Quoted))
    };

    // Skip: CREATE [TEMP | TEMPORARY] TRIGGER [IF NOT EXISTS] [schema .] trigger_name
    if is_word(&toks, i, "CREATE") {
        i += 1;
        if is_word(&toks, i, "TEMP") || is_word(&toks, i, "TEMPORARY") { i += 1; }
        if is_word(&toks, i, "TRIGGER") { i += 1; }
        if is_word(&toks, i, "IF") && is_word(&toks, i + 1, "NOT") && is_word(&toks, i + 2, "EXISTS") {
            i += 3;
        }
        if is_ident(&toks, i) {
            i += 1;
            if matches!(toks.get(i).map(|t| t.tok), Some(Tok::Dot)) && is_ident(&toks, i + 1) {
                i += 2;
            }
        }
    }

    let timing = if is_word(&toks, i, "INSTEAD") && is_word(&toks, i + 1, "OF") {
        i += 2;
        "INSTEAD OF"
    } else if is_word(&toks, i, "AFTER") {
        i += 1;
        "AFTER"
    } else if is_word(&toks, i, "BEFORE") {
        i += 1;
        "BEFORE"
    } else {
        "BEFORE"
    };

    let mut event = "";
    while i < toks.len() {
        match toks[i].tok {
            Tok::Word(w) if w.eq_ignore_ascii_case("ON") => break,
            Tok::Word(w) if w.eq_ignore_ascii_case("INSERT") => { event = "INSERT"; break; }
            Tok::Word(w) if w.eq_ignore_ascii_case("UPDATE") => { event = "UPDATE"; break; }
            Tok::Word(w) if w.eq_ignore_ascii_case("DELETE") => { event = "DELETE"; break; }
            _ => i += 1,
        }
    }
    (timing.into(), event.into())
}

fn empty_result(query_id: QueryId, rows_affected: Option<u64>, started: Instant, in_transaction: bool) -> QueryResult {
    QueryResult { query_id, columns: Vec::new(), rows: Vec::new(), rows_affected, truncated: false, elapsed_ms: started.elapsed().as_millis() as u64, in_transaction }
}

#[async_trait]
impl DatabaseDriver for SqliteDriver {
    fn kind(&self) -> DatabaseKind { DatabaseKind::Sqlite }
    async fn check(&self) -> Result<String, DatabaseError> { Ok(format!("内置 SQLite {}，无需额外安装客户端", rusqlite::version())) }

    async fn connect(&self, config: ConnectionConfig, _s: Option<Secret>) -> Result<ConnectionSummary, DatabaseError> {
        let session = Arc::new(open_sqlite(config)?);
        let server_version = session.server_version();
        let id = ConnectionId(format!("sqlite-{}", self.next.fetch_add(1, Ordering::SeqCst)));
        lock(&self.sessions).insert(id.clone(), session);
        Ok(ConnectionSummary { id, kind: DatabaseKind::Sqlite, server_version })
    }

    async fn test_connection(&self, config: ConnectionConfig, _s: Option<Secret>) -> Result<ConnectionSummary, DatabaseError> {
        let ConnectionConfig::Sqlite { path, read_only } = config else {
            return Err(DatabaseError::InvalidConfig { message: format!("expected a Sqlite config, got {:?}", config.kind()) });
        };
        match resolve_target(&path)? {
            SqliteTarget::Memory => {
                let session = Session::open_target(&SqliteTarget::Memory, read_only, false)?;
                Ok(ConnectionSummary { id: ConnectionId("test".into()), kind: DatabaseKind::Sqlite, server_version: session.server_version() })
            }
            SqliteTarget::File(resolved) => {
                if resolved.exists() || resolved.symlink_metadata().is_ok() {
                    let session = Session::open_target(&SqliteTarget::File(resolved), read_only, false)?;
                    Ok(ConnectionSummary { id: ConnectionId("test".into()), kind: DatabaseKind::Sqlite, server_version: session.server_version() })
                } else if read_only {
                    Err(DatabaseError::ConnectionFailed {
                        message: format!("database file does not exist: {}", resolved.display()),
                    })
                } else {
                    let parent = match resolved.parent() {
                        Some(p) if !p.as_os_str().is_empty() => p,
                        _ => Path::new("."),
                    };
                    let meta = std::fs::metadata(parent).map_err(|e| DatabaseError::ConnectionFailed {
                        message: format!("parent directory {} is not accessible: {e}", parent.display()),
                    })?;
                    if !meta.is_dir() {
                        return Err(DatabaseError::ConnectionFailed {
                            message: format!("parent path {} is not a directory", parent.display()),
                        });
                    }
                    if meta.permissions().readonly() {
                        return Err(DatabaseError::ConnectionFailed {
                            message: format!("parent directory {} is not writable", parent.display()),
                        });
                    }
                    Ok(ConnectionSummary {
                        id: ConnectionId("test".into()),
                        kind: DatabaseKind::Sqlite,
                        server_version: Some(format!("SQLite {}（文件尚不存在，连接时将自动创建）", rusqlite::version())),
                    })
                }
            }
        }
    }

    async fn disconnect(&self, id: &ConnectionId) -> Result<(), DatabaseError> {
        let session = lock(&self.sessions).remove(id).ok_or_else(|| DatabaseError::UnknownConnection { connection: id.clone() })?;
        session.interrupt.interrupt();
        if let Ok(conn) = session.conn.lock() { let _ = Session::end_tx(&conn, false); }
        Ok(())
    }

    async fn list_schemas(&self, id: &ConnectionId) -> Result<Vec<SchemaInfo>, DatabaseError> {
        self.with_conn(id, |conn| query_vec(conn, "PRAGMA database_list", [], |r| Ok(SchemaInfo { name: r.get(1)? })))
    }

    async fn list_tables(&self, id: &ConnectionId, schema: &str) -> Result<Vec<TableInfo>, DatabaseError> {
        self.with_conn(id, |conn| list_by_kind(conn, schema, "table", ObjectKind::Table))
    }

    async fn list_views(&self, id: &ConnectionId, schema: &str) -> Result<Vec<TableInfo>, DatabaseError> {
        self.with_conn(id, |conn| list_by_kind(conn, schema, "view", ObjectKind::View))
    }

    async fn describe_table(&self, id: &ConnectionId, schema: &str, table: &str) -> Result<TableDescription, DatabaseError> {
        self.with_conn(id, |conn| {
            let (columns, _) = read_table_columns_with_pk(conn, schema, table)?;
            if columns.is_empty() {
                return Err(DatabaseError::Query { message: format!("table or view {schema}.{table} not found"), sql_state: None });
            }
            let sql = format!("SELECT type FROM {} WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view') LIMIT 1", master_table(schema));
            let kind = if conn.query_row(&sql, [table], |r| r.get::<_, String>(0)).ok().as_deref() == Some("view") { ObjectKind::View } else { ObjectKind::Table };
            Ok(TableDescription { table: TableInfo { schema: schema.into(), name: table.into(), kind }, columns })
        })
    }

    async fn describe_details(&self, id: &ConnectionId, schema: &str, table: &str) -> Result<TableDetails, DatabaseError> {
        self.with_conn(id, |conn| {
            let obj_sql = format!(
                "SELECT type, sql FROM {} WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view') LIMIT 1",
                master_table(schema)
            );
            let Some((obj_type, obj_ddl)) = conn
                .query_row(&obj_sql, [table], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)))
                .optional()
                .map_err(query_error)?
            else {
                return Err(DatabaseError::Query {
                    message: format!("table or view {schema}.{table} not found"),
                    sql_state: None,
                });
            };
            let mut details = TableDetails { stats: TableStats { temporary: schema.eq_ignore_ascii_case("temp"), ..TableStats::default() }, ..TableDetails::default() };
            details.triggers = list_triggers(conn, schema, table)?;
            if obj_type == "view" {
                details.view_query = obj_ddl;
                return Ok(details);
            }
            let (_, pk_cols) = read_table_columns_with_pk(conn, schema, table)?;
            if !pk_cols.is_empty() {
                details.constraints.push(ConstraintInfo {
                    name: format!("PK_{table}"), kind: ConstraintKind::PrimaryKey, columns: pk_cols,
                    enabled: true, validated: true, generated_name: true, condition: None, references: None,
                });
            }
            let idx_sql = format!("PRAGMA {}index_list({})", schema_prefix(schema), quote_ident(table));
            for (idx_name, unique, origin) in query_vec(conn, &idx_sql, [], |r| Ok((r.get::<_, String>(1)?, r.get::<_, i64>(2)? != 0, r.get::<_, String>(3).unwrap_or_default())))? {
                let xsql = format!("PRAGMA {}index_xinfo({})", schema_prefix(schema), quote_ident(&idx_name));
                let idx_cols: Vec<IndexColumn> = query_vec(conn, &xsql, [], |r| Ok((r.get::<_, i64>(5).unwrap_or(1), r.get::<_, Option<String>>(2).unwrap_or(None), r.get::<_, i64>(3).unwrap_or(0) != 0)))?
                    .into_iter().filter(|(k, _, _)| *k != 0)
                    .map(|(_, col, descending)| IndexColumn { expression: col.is_none(), name: col.unwrap_or_else(|| "<expr>".into()), descending })
                    .collect();
                let constraint = match origin.as_str() {
                    "pk" => Some(format!("PK_{table}")),
                    "u" => {
                        details.constraints.push(ConstraintInfo {
                            name: idx_name.clone(), kind: ConstraintKind::Unique, columns: idx_cols.iter().map(|c| c.name.clone()).collect(),
                            enabled: true, validated: true, generated_name: idx_name.starts_with("sqlite_autoindex_"), condition: None, references: None,
                        });
                        Some(idx_name.clone())
                    }
                    _ => None,
                };
                details.indexes.push(IndexInfo { name: idx_name, columns: idx_cols, unique, index_type: "BTREE".into(), status: "VALID".into(), constraint });
            }
            for (fid, target, from, to, on_delete) in list_foreign_keys(conn, schema, table)? {
                details.constraints.push(ConstraintInfo {
                    name: format!("FK_{table}_{fid}"), kind: ConstraintKind::ForeignKey, columns: from, enabled: true, validated: true, generated_name: true, condition: None,
                    references: Some(ForeignKeyTarget { schema: schema.into(), table: target, columns: to, on_delete }),
                });
            }
            let cand_sql = format!("SELECT name FROM {} WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND sql LIKE '%REFERENCES%' COLLATE NOCASE ORDER BY name", master_table(schema));
            for other in query_vec(conn, &cand_sql, [], |r| r.get::<_, String>(0))? {
                for (fid, target, from, to, on_delete) in list_foreign_keys(conn, schema, &other)? {
                    if target.eq_ignore_ascii_case(table) {
                        details.referenced_by.push(ReferencingKey {
                            name: format!("FK_{other}_{fid}"), schema: schema.into(), table: other.clone(),
                            columns: from, referenced_columns: to, on_delete, enabled: true,
                        });
                    }
                }
            }
            Ok(details)
        })
    }

    async fn object_ddl(&self, id: &ConnectionId, schema: &str, name: &str) -> Result<String, DatabaseError> {
        self.with_conn(id, |conn| {
            let sql = format!(
                "SELECT type, sql FROM {} WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view', 'trigger') \
                 ORDER BY CASE type WHEN 'table' THEN 0 WHEN 'view' THEN 1 ELSE 2 END LIMIT 1",
                master_table(schema)
            );
            let row = conn
                .query_row(&sql, [name], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)))
                .optional()
                .map_err(query_error)?;
            let Some((obj_type, Some(ddl))) = row else {
                return Err(DatabaseError::Query { message: format!("{schema}.{name} 不存在"), sql_state: None });
            };
            let mut parts = vec![format_ddl_stmt(&ddl)];
            match obj_type.as_str() {
                "table" => parts.extend(dependent_ddl(conn, schema, name, "'index', 'trigger'")?),
                "view" => parts.extend(dependent_ddl(conn, schema, name, "'trigger'")?),
                _ => {}
            }
            Ok(parts.join("\n\n"))
        })
    }

    async fn list_objects(&self, id: &ConnectionId, schema: &str) -> Result<Vec<SchemaObject>, DatabaseError> {
        self.with_conn(id, |conn| {
            let shadows = shadow_tables(conn, schema)?;
            let sql = format!("SELECT type, name, COALESCE(sql, '') FROM {} WHERE type IN ('table', 'view', 'trigger') AND name NOT LIKE 'sqlite_%' ORDER BY type, name", master_table(schema));
            let raw = query_vec(conn, &sql, [], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)))?;
            let mut out = Vec::with_capacity(raw.len());
            for (kind, name, ddl) in raw {
                if kind == "table" && shadows.contains(&name.to_ascii_lowercase()) {
                    continue;
                }
                let references = if kind == "table" && ddl.to_ascii_uppercase().contains("REFERENCES") {
                    let mut refs: Vec<String> = list_foreign_keys(conn, schema, &name)?.into_iter().map(|(_, t, _, _, _)| t).collect();
                    refs.sort();
                    refs.dedup();
                    refs
                } else { Vec::new() };
                out.push(SchemaObject { kind: kind.to_ascii_uppercase(), name, references });
            }
            Ok(out)
        })
    }

    async fn export_ddl(&self, id: &ConnectionId, schema: &str, kind: &str, name: &str) -> Result<ExportedDdl, DatabaseError> {
        self.with_conn(id, |conn| {
            let lc = kind.trim().to_ascii_lowercase();
            let row = if lc.is_empty() || lc == "auto" {
                let sql = format!(
                    "SELECT type, sql FROM {} WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view', 'trigger') \
                     ORDER BY CASE type WHEN 'table' THEN 0 WHEN 'view' THEN 1 ELSE 2 END LIMIT 1",
                    master_table(schema)
                );
                conn.query_row(&sql, [name], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)))
                    .optional()
                    .map_err(query_error)?
            } else {
                let sql = format!("SELECT type, sql FROM {} WHERE type = ?1 AND name = ?2 COLLATE NOCASE LIMIT 1", master_table(schema));
                conn.query_row(&sql, [lc.as_str(), name], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)))
                    .optional()
                    .map_err(query_error)?
            };
            let Some((resolved_type, ddl)) = row else {
                return Err(DatabaseError::Query { message: format!("{schema}.{name} 不存在"), sql_state: None });
            };
            let ddl = ddl.unwrap_or_default();
            let mut parts = Vec::new();
            if !ddl.trim().is_empty() { parts.push(format_ddl_stmt(&ddl)); }
            if resolved_type == "table" { parts.extend(dependent_ddl(conn, schema, name, "'index'")?); }
            Ok(ExportedDdl { ddl: parts.join("\n\n"), foreign_keys: String::new() })
        })
    }

    async fn execute_query(&self, id: &ConnectionId, request: QueryRequest) -> Result<QueryResult, DatabaseError> {
        let started = Instant::now();
        let stmts = split_statements(&request.sql);
        if stmts.is_empty() {
            let session = self.session(id)?;
            let conn = lock(&session.conn);
            return Ok(empty_result(request.query_id, None, started, !conn.is_autocommit()));
        }
        let all_ro_safe = stmts.iter().all(|s| {
            is_read_sql(s) || transaction_control(s).is_some() || is_deferred_begin(s)
        });
        let single_safe_without_confirm = stmts.len() == 1 && all_ro_safe;
        if !single_safe_without_confirm && !request.allow_mutation {
            return Err(DatabaseError::MutationNotConfirmed);
        }
        let session = self.session(id)?;
        if session.read_only && !all_ro_safe {
            return Err(DatabaseError::Query { message: "attempt to write a readonly database".into(), sql_state: Some("SQLITE_ReadOnly".into()) });
        }
        let key = (id.clone(), request.query_id.clone());
        lock(&self.running).insert(key.clone(), session.clone());
        struct RunGuard<'a>(&'a SqliteDriver, (ConnectionId, QueryId), Arc<Session>);
        impl Drop for RunGuard<'_> {
            fn drop(&mut self) {
                lock(&self.0.running).remove(&self.1);
                let mut st = lock(&self.2.active);
                if st.0.as_ref() == Some(&self.1.1) { st.0 = None; }
                st.1.remove(&self.1.1);
            }
        }
        let _guard = RunGuard(self, key, session.clone());
        let conn = lock(&session.conn);
        {
            let mut st = lock(&session.active);
            if st.1.remove(&request.query_id) { return Err(DatabaseError::Cancelled { query: request.query_id }); }
            st.0 = Some(request.query_id.clone());
        }
        let mut last_result = None;
        let last_idx = stmts.len() - 1;
        for (idx, sql) in stmts.into_iter().enumerate() {
            if idx > 0 && lock(&session.active).1.contains(&request.query_id) {
                return Err(DatabaseError::Cancelled { query: request.query_id });
            }
            if let Some(cmd) = transaction_control(sql) {
                Session::end_tx(&conn, cmd == "commit")?;
                last_result = Some(empty_result(request.query_id.clone(), None, started, !conn.is_autocommit()));
                continue;
            }
            let stmt_is_read = is_read_sql(sql);
            let mut stmt = conn.prepare(sql).map_err(|e| map_cancel_or_query(e, &request.query_id))?;
            if !stmt_is_read && !session.auto_commit.load(Ordering::SeqCst) && conn.is_autocommit() && !cannot_wrap_in_tx(sql) {
                conn.execute_batch("BEGIN").map_err(query_error)?;
            }
            let before_changes = conn.total_changes();
            let col_count = stmt.column_count();
            if col_count == 0 {
                stmt.execute([]).map_err(|e| map_cancel_or_query(e, &request.query_id))?;
                let affected = conn.total_changes().saturating_sub(before_changes);
                last_result = Some(empty_result(request.query_id.clone(), Some(affected), started, !conn.is_autocommit()));
                continue;
            }
            if idx < last_idx {
                let mut rows = stmt.query([]).map_err(|e| map_cancel_or_query(e, &request.query_id))?;
                while rows.next().map_err(|e| map_cancel_or_query(e, &request.query_id))?.is_some() {}
                continue;
            }
            let columns: Vec<QueryColumn> = stmt.columns().iter().map(|c| QueryColumn { name: c.name().into(), data_type: c.decl_type().unwrap_or("ANY").into() }).collect();
            let mut out_rows = Vec::with_capacity((request.max_rows as usize).min(1024));
            let mut truncated = false;
            let mut rows = stmt.query([]).map_err(|e| map_cancel_or_query(e, &request.query_id))?;
            while let Some(row) = rows.next().map_err(|e| map_cancel_or_query(e, &request.query_id))? {
                if out_rows.len() as u32 >= request.max_rows { truncated = true; break; }
                let mut vals = Vec::with_capacity(col_count);
                for i in 0..col_count {
                    vals.push(value_from_ref(row.get_ref(i).map_err(|e| map_cancel_or_query(e, &request.query_id))?));
                }
                out_rows.push(QueryRow(vals));
            }
            drop(rows);
            drop(stmt);
            let affected = conn.total_changes().saturating_sub(before_changes);
            last_result = Some(QueryResult {
                query_id: request.query_id.clone(),
                columns,
                rows: out_rows,
                rows_affected: (!stmt_is_read).then_some(affected),
                truncated,
                elapsed_ms: started.elapsed().as_millis() as u64,
                in_transaction: !conn.is_autocommit(),
            });
        }
        Ok(last_result.unwrap_or_else(|| empty_result(request.query_id, None, started, !conn.is_autocommit())))
    }

    async fn cancel_query(&self, id: &ConnectionId, query: &QueryId) -> Result<(), DatabaseError> {
        let session = lock(&self.running).get(&(id.clone(), query.clone())).cloned().ok_or_else(|| DatabaseError::UnknownQuery { query: query.clone() })?;
        let mut st = lock(&session.active);
        st.1.insert(query.clone());
        if st.0.as_ref() == Some(query) { session.interrupt.interrupt(); }
        Ok(())
    }

    async fn set_auto_commit(&self, id: &ConnectionId, on: bool) -> Result<(), DatabaseError> {
        let session = self.session(id)?;
        let conn = lock(&session.conn);
        if on { Session::end_tx(&conn, true)?; }
        session.auto_commit.store(on, Ordering::SeqCst);
        Ok(())
    }

    async fn commit(&self, id: &ConnectionId) -> Result<(), DatabaseError> { self.with_conn(id, |c| Session::end_tx(c, true)) }
    async fn rollback(&self, id: &ConnectionId) -> Result<(), DatabaseError> { self.with_conn(id, |c| Session::end_tx(c, false)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_target_trims_and_expands_tilde() {
        assert!(matches!(resolve_target(Path::new(" :memory: ")).unwrap(), SqliteTarget::Memory));
        assert!(matches!(resolve_target(Path::new("\t:memory:\n")).unwrap(), SqliteTarget::Memory));
        assert!(matches!(resolve_target(Path::new("   ")), Err(DatabaseError::InvalidConfig { .. })));

        match resolve_target(Path::new("  /tmp/my.db  ")).unwrap() {
            SqliteTarget::File(p) => assert_eq!(p, PathBuf::from("/tmp/my.db")),
            SqliteTarget::Memory => panic!("expected file target"),
        }

        if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty())
            .or_else(|| std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()))
        {
            match resolve_target(Path::new(" ~/sub/app.db ")).unwrap() {
                SqliteTarget::File(p) => assert_eq!(p, PathBuf::from(&home).join("sub/app.db")),
                SqliteTarget::Memory => panic!("expected file target"),
            }
            match resolve_target(Path::new(r"~\sub\app.db")).unwrap() {
                SqliteTarget::File(p) => assert_eq!(p, PathBuf::from(&home).join(r"sub\app.db")),
                SqliteTarget::Memory => panic!("expected file target"),
            }
        }
    }

    #[test]
    fn split_statements_handles_quotes_comments_and_triggers() {
        assert!(split_statements("").is_empty());
        assert!(split_statements("   \n\t ").is_empty());
        assert!(split_statements("-- comment\n/* block */\n;;;").is_empty());

        let s = split_statements("SELECT [a; b] FROM t; SELECT 'x;y', \"z;w\", `q;r`; -- tail");
        assert_eq!(s, vec!["SELECT [a; b] FROM t", "SELECT 'x;y', \"z;w\", `q;r`"]);

        let trig_script = "\
            CREATE TABLE t (id INT);\n\
            CREATE TEMP TRIGGER IF NOT EXISTS tr_audit AFTER INSERT ON t\n\
            BEGIN\n\
              INSERT INTO log VALUES (CASE WHEN NEW.id > 0 THEN 'pos;ok' ELSE 'neg' END);\n\
              -- ; END inside comment\n\
              UPDATE cnt SET n = n + 1;\n\
            END;\n\
            SELECT * FROM t;";
        let parts = split_statements(trig_script);
        assert_eq!(parts.len(), 3, "got: {parts:?}");
        assert_eq!(parts[0], "CREATE TABLE t (id INT)");
        assert!(parts[1].starts_with("CREATE TEMP TRIGGER") && parts[1].ends_with("END"));
        assert_eq!(parts[2], "SELECT * FROM t");

        // Table named `trigger` must not be confused with `CREATE TRIGGER`.
        let tbl = split_statements("CREATE TABLE trigger (id INT); SELECT 1;");
        assert_eq!(tbl, vec!["CREATE TABLE trigger (id INT)", "SELECT 1"]);
    }

    #[test]
    fn deferred_begin_classification() {
        for ok in ["BEGIN", "BEGIN;", "BEGIN TRANSACTION", "BEGIN DEFERRED", "BEGIN DEFERRED TRANSACTION", "/* c */ begin deferred;"] {
            assert!(is_deferred_begin(ok), "expected deferred begin: {ok}");
        }
        for bad in ["BEGIN IMMEDIATE", "BEGIN EXCLUSIVE", "BEGIN IMMEDIATE TRANSACTION", "BEGIN; INSERT INTO t VALUES (1)", "SELECT 1"] {
            assert!(!is_deferred_begin(bad), "expected NOT deferred begin: {bad}");
        }
    }
}
