use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::{SinkExt, pin_mut};
use log::{debug, error, info};
use once_cell::sync::Lazy;
use regex::Regex;
use tokio::io::AsyncReadExt;
use tokio_postgres::Client;
use tokio_postgres::{Error as PgError, error::SqlState};

/// General and safe identifier quoting.
/// Supports "schema.table" or just "table"; escapes `"` characters by doubling them.
fn quote_pg_ident(ident: &str) -> Result<String> {
    if ident.is_empty() {
        error!("empty identifier");
        anyhow::bail!("empty identifier");
    }
    let parts: Vec<&str> = ident.split('.').collect();
    if parts.len() > 2 {
        error!("too many parts in identifier: {ident}");
        anyhow::bail!("too many parts in identifier: {ident}");
    }

    let quoted = parts
        .into_iter()
        .map(|p| {
            if p.is_empty() {
                error!("empty identifier part");
                anyhow::bail!("empty identifier part");
            }
            let esc = p.replace('"', "\"\"");
            Ok(format!("\"{}\"", esc))
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(quoted.join("."))
}

/// Extended whitelist for column type/constraint strings.
/// Returns true if considered safe to embed directly.
fn is_safe_type(t: &str) -> bool {
    let tl = t
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();

    // simple base types (optionally "primary key")
    const BASE_OK: &[&str] = &[
        "text",
        "integer",
        "bigint",
        "smallint",
        "boolean",
        "timestamp",
        "timestamptz",
        "date",
        "real",
        "double precision",
        "bytea",
    ];
    if BASE_OK
        .iter()
        .any(|&b| tl == b || tl == format!("{b} primary key"))
    {
        return true;
    }

    // parameterized types (optionally primary key)
    static RE_PARAM: Lazy<Regex> = Lazy::new(|| {
        Regex::new(
            r"^(varchar\(\d+\)|char\(\d+\)|numeric\(\d+(,\s*\d+)?\)|decimal\(\d+(,\s*\d+)?\))(\s+primary\s+key)?$"
        ).unwrap()
    });
    if RE_PARAM.is_match(&tl) {
        return true;
    }

    // serial family (optionally primary key)
    if [
        "serial",
        "serial primary key",
        "bigserial",
        "bigserial primary key",
        "smallserial",
        "smallserial primary key",
    ]
    .contains(&tl.as_str())
    {
        return true;
    }

    // identity columns (optionally primary key)
    static RE_IDENTITY: Lazy<Regex> = Lazy::new(|| {
        Regex::new(
            r"^(smallint|integer|bigint)\s+generated\s+(always|by default)\s+as\s+identity(\s+primary\s+key)?$"
        ).unwrap()
    });
    if RE_IDENTITY.is_match(&tl) {
        return true;
    }

    // foreign key references (optionally ON DELETE/UPDATE, NOT NULL)
    static RE_FK: Lazy<Regex> = Lazy::new(|| {
        Regex::new(
            r"^(smallint|integer|bigint)\s+references\s+[a-z0-9_]+(\.[a-z0-9_]+)?\s*\(\s*[a-z0-9_]+\s*\)(\s+on\s+(delete|update)\s+(cascade|restrict|no action|set null|set default))*\s*(not null)?$"
        ).unwrap()
    });
    if RE_FK.is_match(&tl) {
        return true;
    }

    false
}

/// Connect using libpq-style params.
/// Example: host=... port=... user=... password=... dbname=...
pub async fn psql_connect(
    username: &str,
    password: &str,
    host: &str,
    port: &str,
    database: &str,
) -> Result<Client> {

    // Construct the connection string
    let db_url = format!(
        "host={} port={} user={} password={} dbname={}",
        host, port, username, password, database
    );

    info!(
        "connecting to PostgreSQL at {}:{} db={}",
        host, port, database
    );

    let (client, connection) = tokio_postgres::connect(&db_url, tokio_postgres::NoTls)
        .await
        .context("Failed to connect to the database")?;

    // Keep the connection running in background
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            error!("Database connection error: {}", e);
        }
    });

    info!("connected to PostgreSQL successfully");
    Ok(client)
}

/// Create table from (name, type) pairs with safety checks.
pub async fn psql_create_table(
    psql_client: &Client,
    table_name: &str,
    rows_type_dict: &[(&str, &str)],
) -> Result<()> {
    let t = quote_pg_ident(table_name)?;

    // Initialize query
    let mut query = format!("CREATE TABLE IF NOT EXISTS {} (", t);

    // Add columns with types
    ensure!(!rows_type_dict.is_empty(), "no columns provided");
    for (i, (col_name, col_type)) in rows_type_dict.iter().enumerate() {
        let c = quote_pg_ident(col_name)?;
        if !is_safe_type(col_type) {
            error!("unsupported/unsafe SQL type: {}", col_type);
            anyhow::bail!("Unsupported/unsafe SQL type: {}", col_type);
        }
        query.push_str(&format!("{} {}", c, col_type));
        if i + 1 < rows_type_dict.len() {
            query.push_str(", ");
        }
    }
    query.push(')');

    // Log and execute
    info!("creating table with query: {}", query);

    psql_client
        .execute(&query, &[])
        .await
        .with_context(|| format!("Error creating table {}", table_name))?;

    info!("table {} created/ensured", table_name);
    Ok(())
}

/// Load data from CSV into table using COPY with explicit columns.
pub async fn psql_insert_data_from_csv(
    psql_client: &Client,
    table_name: &str,
    csv_file_path: &str,
    columns: &[&str], // mandatory
) -> Result<()> {
    ensure!(!columns.is_empty(), "columns list must not be empty");

    let t = quote_pg_ident(table_name)?;
    let quoted_cols: Result<Vec<String>> = columns.iter().map(|c| quote_pg_ident(c)).collect();
    let copy_command = format!(
        "COPY {} ({}) FROM STDIN WITH (FORMAT csv, HEADER true)",
        t,
        quoted_cols?.join(", ")
    );

    info!("starting COPY into {} from {}", t, csv_file_path);
    debug!("COPY command -> {}", copy_command);

    let file = tokio::fs::File::open(csv_file_path)
        .await
        .with_context(|| format!("Failed to open CSV file: {}", csv_file_path))?;

    let sink = psql_client
        .copy_in(&copy_command)
        .await
        .context("Failed to initiate COPY IN command")?;

    pin_mut!(sink);

    let mut reader = tokio::io::BufReader::new(file);

    // Loading file in chunks
    let mut buffer = vec![0u8; 8192];

    loop {
        let n = reader
            .read(&mut buffer)
            .await
            .context("Failed to read from CSV file")?;
        if n == 0 {
            break;
        }

        if let Err(e) = sink
            .as_mut()
            .send(Bytes::copy_from_slice(&buffer[..n]))
            .await
        {
            log_pg_error(&e);
            return Err(e).context("Failed to write data to database");
        }
    }

    if let Err(e) = sink.as_mut().close().await {
        log_pg_error(&e);
        return Err(e).context("Failed to finalize COPY operation");
    }

    info!("COPY finished into {} from {}", t, csv_file_path);
    Ok(())
}

// Running General Querys
pub async fn psql_run_query(psql_client: &Client, query: &str) -> Result<Vec<tokio_postgres::Row>> {
    info!("running query: {}", query);
    match psql_client.query(query, &[]).await {
        Ok(rows) => {
            info!("query executed, retrieved {} rows", rows.len());
            Ok(rows)
        }
        Err(e) => {
            log_pg_error(&e); // <--- kritik satır
            Err(e).context(format!("Failed to execute query: {}", query))
        }
    }
}

fn log_pg_error(e: &PgError) {
    if let Some(db) = e.as_db_error() {
        // temel
        error!(
            "PG ERROR {}: {}",
            db.code().code(), // SQLSTATE Code
            db.message()      // Error message
        );
        // Details
        if let Some(c) = db.constraint() {
            error!("  constraint: {}", c);
        }
        if let Some(s) = db.schema() {
            error!("  schema: {}", s);
        }
        if let Some(t) = db.table() {
            error!("  table: {}", t);
        }
        if let Some(col) = db.column() {
            error!("  column: {}", col);
        }
        if let Some(d) = db.detail() {
            error!("  detail: {}", d);
        }
        if let Some(h) = db.hint() {
            error!("  hint: {}", h);
        }
        if let Some(w) = db.where_() {
            error!("  where: {}", w);
        }

        // Foreign key violation
        if db.code() == &SqlState::FOREIGN_KEY_VIOLATION {
            error!("  -> FOREIGN KEY violation detected");
        }
    } else {
        // non-DB error
        error!("PG ERROR (non-DB): {}", e);
    }
}


// The function to create example tables for EY case study
pub async fn create_ey_tables(psql_client: &Client) -> Result<()> {
    let _ = psql_create_table(
        &psql_client,
        "teams",
        &vec![
            ("team_id", "SERIAL PRIMARY KEY"),
            ("team_name", "VARCHAR(100)"),
        ],
    )
    .await;

    let _ = psql_create_table(
        &psql_client,
        "clients",
        &vec![
            ("client_id", "SERIAL PRIMARY KEY"),
            ("client_name", "VARCHAR(100)"),
        ],
    )
    .await;

    let _ = psql_create_table(
        &psql_client,
        "tickets",
        &vec![
            ("ticket_id", "SERIAL PRIMARY KEY"),
            ("team_id", "INTEGER REFERENCES teams(team_id)"),
            ("ticket_date", "DATE"),
            ("resolution_date", "DATE"),
            ("client_id", "INTEGER REFERENCES clients(client_id)"),
        ],
    )
    .await;

    Ok(())
}

// The function to insert test data for EY case study
pub async fn insert_ey_data(psql_client: &Client) -> Result<()> {
    let _ = psql_insert_data_from_csv(
        &psql_client,
        "teams",
        "src/data/teams.csv",
        &vec!["team_id", "team_name"],
    )
    .await;
    let _ = psql_insert_data_from_csv(
        &psql_client,
        "clients",
        "src/data/clients.csv",
        &vec!["client_id", "client_name"],
    )
    .await;
    let _ = psql_insert_data_from_csv(
        &psql_client,
        "tickets",
        "src/data/tickets.csv",
        &vec![
            "ticket_id",
            "team_id",
            "ticket_date",
            "resolution_date",
            "client_id",
        ],
    )
    .await;

    Ok(())
}
