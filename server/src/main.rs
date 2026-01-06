// Monitoring Server in Rust using Axum and SQLx v0.7
// Cargo.toml dependencies:
// [dependencies]
// tokio = { version = "1", features = ["full"] }
// axum = "0.7"
// serde = { version = "1", features = ["derive"] }
// serde_json = "1"
// sqlx = { version = "0.7", features = ["runtime-tokio-native-tls", "postgres", "chrono"] }
// chrono = { version = "0.4", features = ["serde"] }
// tower = "0.4"
// tower-http = { version = "0.5", features = ["fs", "trace"] }
// tokio-stream = "0.1"
// tracing = "0.1"
// tracing-subscriber = "0.3"
// toml = "0.8"

use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{Html, Sse},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};
use std::convert::Infallible;
use std::env;
use std::fs;
use std::sync::Arc;
use std::time::Duration;
use tokio_stream::{wrappers::IntervalStream, StreamExt};
use tower_http::trace::TraceLayer;
use tracing::info;

const CONFIG_FILE: &str = "server_config.toml";

#[derive(Debug, Clone, Deserialize)]
struct ServerConfig {
    #[serde(default)]
    database: DatabaseConfig,
    #[serde(default)]
    server: HTTPConfig,
    #[serde(default)]
    timeout: TimeoutConfig,
}

#[derive(Debug, Clone, Deserialize)]
struct DatabaseConfig {
    #[serde(default = "default_db_host")]
    host: String,
    #[serde(default = "default_db_port")]
    port: String,
    #[serde(default = "default_db_user")]
    user: String,
    #[serde(default = "default_db_password")]
    password: String,
    #[serde(default = "default_db_name")]
    name: String,
}

#[derive(Debug, Clone, Deserialize)]
struct HTTPConfig {
    #[serde(default = "default_server_port")]
    port: String,
    #[serde(default = "default_api_key")]
    api_key: String,
}

#[derive(Debug, Clone, Deserialize)]
struct TimeoutConfig {
    #[serde(default = "default_expire_seconds")]
    default_expire_seconds: i32,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            host: default_db_host(),
            port: default_db_port(),
            user: default_db_user(),
            password: default_db_password(),
            name: default_db_name(),
        }
    }
}

impl Default for HTTPConfig {
    fn default() -> Self {
        Self {
            port: default_server_port(),
            api_key: default_api_key(),
        }
    }
}

impl Default for TimeoutConfig {
    fn default() -> Self {
        Self {
            default_expire_seconds: default_expire_seconds(),
        }
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            database: DatabaseConfig::default(),
            server: HTTPConfig::default(),
            timeout: TimeoutConfig::default(),
        }
    }
}

fn default_db_host() -> String { "192.168.1.226".to_string() }
fn default_db_port() -> String { "5432".to_string() }
fn default_db_user() -> String { "valperserver".to_string() }
fn default_db_password() -> String { "w0D1t1m3!".to_string() }
fn default_db_name() -> String { "monitorineitor".to_string() }
fn default_server_port() -> String { "8080".to_string() }
fn default_api_key() -> String { "t3s-mon-Bx9nMyG8dmy7cflwNLhyAgaa3D3a0eLS".to_string() }
fn default_expire_seconds() -> i32 { 180 }

#[derive(Debug, Clone)]
struct AppState {
    db: PgPool,
    api_key: String,
    default_expire_timeout: i32,
}

#[derive(Debug, Deserialize)]
struct StatusReport {
    company_id: String,
    timestamp: String,
    agent_status: String,
    #[serde(default)]
    expire_timeout: i32,
    resources: Vec<ResourceStatus>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ResourceStatus {
    name: String,
    resource_type: String,
    target: String,
    status: String,
    message: String,
    response_time_ms: Option<i64>,
}

#[derive(Debug, Serialize)]
struct CompanySummary {
    company_id: String,
    last_seen: NaiveDateTime,
    agent_status: String,
    is_expired: bool,
    expire_timeout: i32,
    total_resources: i64,
    up_resources: i64,
    down_resources: i64,
    unknown_resources: i64,
}

#[derive(Debug, Serialize)]
struct ResourceDetail {
    name: String,
    resource_type: String,
    target: String,
    status: String,
    message: String,
    response_time_ms: Option<i32>,
    last_checked: NaiveDateTime,
}

fn load_server_config() -> ServerConfig {
    // Try to load from TOML file first
    if let Ok(content) = fs::read_to_string(CONFIG_FILE) {
        match toml::from_str(&content) {
            Ok(config) => {
                info!("Loaded server config from {}", CONFIG_FILE);
                return config;
            }
            Err(e) => {
                tracing::warn!("Error parsing server config: {}. Falling back to env/defaults.", e);
            }
        }
    }

    // Fall back to environment variables or defaults
    ServerConfig {
        database: DatabaseConfig {
            host: env::var("DB_HOST").unwrap_or_else(|_| default_db_host()),
            port: env::var("DB_PORT").unwrap_or_else(|_| default_db_port()),
            user: env::var("DB_USER").unwrap_or_else(|_| default_db_user()),
            password: env::var("DB_PASSWORD").unwrap_or_else(|_| default_db_password()),
            name: env::var("DB_NAME").unwrap_or_else(|_| default_db_name()),
        },
        server: HTTPConfig {
            port: env::var("SERVER_PORT").unwrap_or_else(|_| default_server_port()),
            api_key: env::var("API_KEY").unwrap_or_else(|_| default_api_key()),
        },
        timeout: TimeoutConfig {
            default_expire_seconds: env::var("DEFAULT_EXPIRE_SECONDS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or_else(default_expire_seconds),
        },
    }
}

async fn init_db(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS companies (
            company_id VARCHAR(255) PRIMARY KEY,
            last_seen TIMESTAMP NOT NULL,
            agent_status VARCHAR(50) NOT NULL,
            expire_timeout INTEGER NOT NULL DEFAULT 180,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS resources (
            id SERIAL PRIMARY KEY,
            company_id VARCHAR(255) NOT NULL,
            name VARCHAR(255) NOT NULL,
            resource_type VARCHAR(50) NOT NULL,
            target VARCHAR(500) NOT NULL,
            status VARCHAR(50) NOT NULL,
            message TEXT,
            response_time_ms INTEGER,
            last_checked TIMESTAMP NOT NULL,
            FOREIGN KEY (company_id) REFERENCES companies(company_id) ON DELETE CASCADE
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query("CREATE INDEX IF NOT EXISTS idx_company_id ON resources(company_id)")
        .execute(pool)
        .await?;

    sqlx::query("CREATE INDEX IF NOT EXISTS idx_last_checked ON resources(last_checked)")
        .execute(pool)
        .await?;

    // Add expire_timeout column if it doesn't exist (for existing databases)
    let _ = sqlx::query(
        r#"
        DO $$ 
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM information_schema.columns 
                WHERE table_name='companies' AND column_name='expire_timeout'
            ) THEN
                ALTER TABLE companies ADD COLUMN expire_timeout INTEGER NOT NULL DEFAULT 180;
            END IF;
        END $$;
        "#,
    )
    .execute(pool)
    .await;

    info!("✓ Database initialized successfully");
    Ok(())
}

async fn handle_status_report(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(mut report): Json<StatusReport>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let auth_header = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    let expected_auth = format!("Bearer {}", state.api_key);
    if auth_header != expected_auth {
        return Err(StatusCode::UNAUTHORIZED);
    }

    // Use default expire timeout if not provided
    if report.expire_timeout == 0 {
        report.expire_timeout = state.default_expire_timeout;
    }

    let timestamp = DateTime::parse_from_rfc3339(&report.timestamp)
        .map(|dt| dt.naive_utc())
        .unwrap_or_else(|_| chrono::Utc::now().naive_utc());

    let mut tx = state.db.begin().await.map_err(|e| {
        tracing::error!("Failed to begin transaction: {}", e);
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    sqlx::query(
        r#"
        INSERT INTO companies (company_id, last_seen, agent_status, expire_timeout)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (company_id) 
        DO UPDATE SET last_seen = $2, agent_status = $3, expire_timeout = $4
        "#,
    )
    .bind(&report.company_id)
    .bind(timestamp)
    .bind(&report.agent_status)
    .bind(report.expire_timeout)
    .execute(&mut *tx)
    .await
    .map_err(|e| {
        tracing::error!("Failed to upsert company: {}", e);
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    sqlx::query("DELETE FROM resources WHERE company_id = $1")
        .bind(&report.company_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            tracing::error!("Failed to delete old resources: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    for resource in &report.resources {
        sqlx::query(
            r#"
            INSERT INTO resources (company_id, name, resource_type, target, status, message, response_time_ms, last_checked)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
        )
        .bind(&report.company_id)
        .bind(&resource.name)
        .bind(&resource.resource_type)
        .bind(&resource.target)
        .bind(&resource.status)
        .bind(&resource.message)
        .bind(resource.response_time_ms.map(|v| v as i32))
        .bind(timestamp)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            tracing::error!("Failed to insert resource: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    }

    tx.commit().await.map_err(|e| {
        tracing::error!("Failed to commit transaction: {}", e);
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    info!(
        "✓ Received status report from {} ({} resources, expires in {}s)",
        report.company_id,
        report.resources.len(),
        report.expire_timeout
    );

    Ok(Json(serde_json::json!({"status": "ok"})))
}

async fn get_company_summaries(pool: &PgPool) -> Result<Vec<CompanySummary>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        SELECT 
            c.company_id,
            c.last_seen,
            c.agent_status,
            c.expire_timeout,
            COUNT(r.id) as total,
            COUNT(CASE WHEN r.status = 'up' THEN 1 END) as up,
            COUNT(CASE WHEN r.status = 'down' THEN 1 END) as down,
            COUNT(CASE WHEN r.status NOT IN ('up', 'down') THEN 1 END) as unknown
        FROM companies c
        LEFT JOIN resources r ON c.company_id = r.company_id
        GROUP BY c.company_id, c.last_seen, c.agent_status, c.expire_timeout
        ORDER BY c.company_id
        "#,
    )
    .fetch_all(pool)
    .await?;

    let now = chrono::Utc::now().naive_utc();

    let summaries = rows
        .iter()
        .map(|row| {
            let last_seen: NaiveDateTime = row.get("last_seen");
            let expire_timeout: i32 = row.get("expire_timeout");
            let elapsed = now.signed_duration_since(last_seen);
            let is_expired = elapsed.num_seconds() > expire_timeout as i64;

            CompanySummary {
                company_id: row.get("company_id"),
                last_seen,
                agent_status: row.get("agent_status"),
                is_expired,
                expire_timeout,
                total_resources: row.get("total"),
                up_resources: row.get("up"),
                down_resources: row.get("down"),
                unknown_resources: row.get("unknown"),
            }
        })
        .collect();

    Ok(summaries)
}

async fn get_company_resources(
    pool: &PgPool,
    company_id: &str,
) -> Result<Vec<ResourceDetail>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        SELECT name, resource_type, target, status, message, response_time_ms, last_checked
        FROM resources
        WHERE company_id = $1
        ORDER BY name
        "#,
    )
    .bind(company_id)
    .fetch_all(pool)
    .await?;

    let resources = rows
        .iter()
        .map(|row| ResourceDetail {
            name: row.get("name"),
            resource_type: row.get("resource_type"),
            target: row.get("target"),
            status: row.get("status"),
            message: row.get("message"),
            response_time_ms: row.get("response_time_ms"),
            last_checked: row.get("last_checked"),
        })
        .collect();

    Ok(resources)
}

async fn handle_dashboard(State(state): State<Arc<AppState>>) -> Result<Html<String>, StatusCode> {
    let summaries = get_company_summaries(&state.db)
        .await
        .map_err(|e| {
            tracing::error!("Failed to get summaries: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let html = render_dashboard(&summaries);
    Ok(Html(html))
}

async fn handle_company_detail(
    State(state): State<Arc<AppState>>,
    Path(company_id): Path<String>,
) -> Result<Html<String>, StatusCode> {
    let resources = get_company_resources(&state.db, &company_id)
        .await
        .map_err(|e| {
            tracing::error!("Failed to get resources: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let html = render_company_detail(&company_id, &resources);
    Ok(Html(html))
}

async fn handle_sse(
    State(state): State<Arc<AppState>>,
) -> Sse<impl tokio_stream::Stream<Item = Result<axum::response::sse::Event, Infallible>>> {
    let stream = IntervalStream::new(tokio::time::interval(Duration::from_secs(3)))
        .then(move |_| {
            let state = state.clone();
            async move {
                match get_company_summaries(&state.db).await {
                    Ok(summaries) => {
                        let json = serde_json::to_string(&summaries).unwrap_or_default();
                        Ok(axum::response::sse::Event::default().data(json))
                    }
                    Err(e) => {
                        tracing::error!("SSE error: {}", e);
                        Ok(axum::response::sse::Event::default().data("[]"))
                    }
                }
            }
        });

    Sse::new(stream).keep_alive(
        axum::response::sse::KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    )
}

fn render_dashboard(summaries: &[CompanySummary]) -> String {
    let mut companies_html = String::new();

    if summaries.is_empty() {
        companies_html.push_str("<p>No companies reporting yet.</p>");
    } else {
        for summary in summaries {
            let status_class = if summary.is_expired {
                "status-orange"
            } else if summary.down_resources > 0 {
                "status-red"
            } else {
                "status-green"
            };
            
            let agent_status_class = if summary.is_expired { "expired" } else { &summary.agent_status };
            let status_text = if summary.is_expired { "⚠ EXPIRED" } else { &summary.agent_status };
            let last_seen_class = if summary.is_expired { "warning" } else { "" };
            let expired_info = if summary.is_expired {
                format!("({}s+)", summary.expire_timeout)
            } else {
                String::new()
            };

            companies_html.push_str(&format!(
                r#"
                <div class="company-card {}" onclick="window.location.href='/company/{}'">
                    <div class="company-header">
                        <span class="company-name">{}</span>
                        <span class="agent-status {}">{}</span>
                    </div>
                    <div class="stats">
                        <div class="stat">
                            <span class="stat-label">Total:</span>
                            <span class="stat-value">{}</span>
                        </div>
                        <div class="stat up">
                            <span class="stat-label">Up:</span>
                            <span class="stat-value">{}</span>
                        </div>
                        <div class="stat down">
                            <span class="stat-label">Down:</span>
                            <span class="stat-value">{}</span>
                        </div>
                        {}
                    </div>
                    <div class="last-seen {}">Last: {} {}</div>
                </div>
                "#,
                status_class,
                summary.company_id,
                summary.company_id,
                agent_status_class,
                status_text,
                summary.total_resources,
                summary.up_resources,
                summary.down_resources,
                if summary.unknown_resources > 0 {
                    format!(
                        r#"<div class="stat unknown"><span class="stat-label">Unknown:</span><span class="stat-value">{}</span></div>"#,
                        summary.unknown_resources
                    )
                } else {
                    String::new()
                },
                last_seen_class,
                summary.last_seen.format("%H:%M:%S"),
                expired_info
            ));
        }
    }

    DASHBOARD_TEMPLATE.replace("{companies}", &companies_html)
}

fn render_company_detail(company_id: &str, resources: &[ResourceDetail]) -> String {
    let mut resources_html = String::new();

    if resources.is_empty() {
        resources_html.push_str("<p>No resources found for this company.</p>");
    } else {
        for resource in resources {
            let response_time = if let Some(ms) = resource.response_time_ms {
                format!(
                    r#"<span class="label">Response:</span><span>{}ms</span>"#,
                    ms
                )
            } else {
                String::new()
            };

            resources_html.push_str(&format!(
                r#"
                <div class="resource {}">
                    <div class="resource-header">
                        <span class="resource-name">{}</span>
                        <span class="status-badge {}">{}</span>
                    </div>
                    <div class="resource-details">
                        <span class="label">Type:</span><span>{}</span>
                        <span class="label">Target:</span><span>{}</span>
                        <span class="label">Message:</span><span>{}</span>
                        {}
                        <span class="label">Checked:</span><span>{}</span>
                    </div>
                </div>
                "#,
                resource.status,
                resource.name,
                resource.status,
                resource.status,
                resource.resource_type,
                resource.target,
                resource.message,
                response_time,
                resource.last_checked.format("%Y-%m-%d %H:%M:%S")
            ));
        }
    }

    COMPANY_TEMPLATE
        .replace("{company_id}", company_id)
        .replace("{resource_count}", &resources.len().to_string())
        .replace("{resources}", &resources_html)
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    info!("Starting monitoring server...");

    let config = load_server_config();

    let database_url = format!(
        "postgres://{}:{}@{}:{}/{}",
        config.database.user,
        config.database.password,
        config.database.host,
        config.database.port,
        config.database.name
    );

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await
        .expect("Failed to connect to database");

    init_db(&pool).await.expect("Failed to initialize database");

    let state = Arc::new(AppState {
        db: pool,
        api_key: config.server.api_key,
        default_expire_timeout: config.timeout.default_expire_seconds,
    });

    let app = Router::new()
        .route("/api/status", post(handle_status_report))
        .route("/", get(handle_dashboard))
        .route("/company/:company_id", get(handle_company_detail))
        .route("/events", get(handle_sse))
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let addr = format!("0.0.0.0:{}", config.server.port);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .expect("Failed to bind to address");

    info!("Server listening on {}", addr);
    info!("Dashboard: http://localhost:{}", config.server.port);

    axum::serve(listener, app)
        .await
        .expect("Server failed to start");
}

const DASHBOARD_TEMPLATE: &str = r#"<!DOCTYPE html>
<html>
<head>
    <title>Monitoring Dashboard</title>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        
        body { 
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; 
            background: #f5f5f5; 
            padding: 20px;
            transition: background 0.3s;
        }
        
        body.dark { background: #1a1a1a; }
        body.dark h1 { color: #e0e0e0; }
        body.dark .controls { background: #2a2a2a; border-color: #3a3a3a; }
        body.dark .controls button { background: #3a3a3a; color: #e0e0e0; border-color: #4a4a4a; }
        body.dark .controls button.active { background: #4a90e2; }
        body.dark .company-card { box-shadow: 0 2px 8px rgba(0,0,0,0.5); }
        body.dark .company-name { color: #e0e0e0; }
        body.dark .stat-label { color: #aaa; }
        body.dark .last-seen { color: #aaa; }
        body.dark a { color: #6ab7ff; }
        
        .header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 20px;
            flex-wrap: wrap;
            gap: 15px;
        }
        h1 { color: #333; margin: 0; }
        
        .controls {
            display: flex;
            gap: 15px;
            padding: 10px 15px;
            background: white;
            border-radius: 8px;
            border: 1px solid #ddd;
            box-shadow: 0 2px 4px rgba(0,0,0,0.1);
        }
        
        .control-group {
            display: flex;
            gap: 5px;
            align-items: center;
        }
        
        .control-group label {
            font-size: 0.85em;
            color: #666;
            margin-right: 5px;
        }
        
        body.dark .control-group label { color: #aaa; }
        
        .controls button {
            padding: 6px 12px;
            border: 1px solid #ddd;
            background: white;
            border-radius: 6px;
            cursor: pointer;
            font-size: 0.9em;
            transition: all 0.2s;
        }
        
        .controls button:hover { background: #f0f0f0; }
        .controls button.active { background: #007bff; color: white; border-color: #007bff; }
        body.dark .controls button:hover { background: #4a4a4a; }
        
        .container { max-width: 1400px; margin: 0 auto; }
        
        #companies.flow {
            display: flex;
            flex-wrap: wrap;
            gap: 15px;
        }
        
        #companies.flow .company-card {
            flex: 0 0 auto;
            min-width: 280px;
            max-width: 350px;
        }
        
        #companies.lines .company-card {
            margin-bottom: 10px;
        }
        
        .company-card {
            padding: 15px 20px;
            border-radius: 8px;
            box-shadow: 0 2px 4px rgba(0,0,0,0.1);
            transition: transform 0.2s, box-shadow 0.2s;
            cursor: pointer;
        }

        .company-card:hover {
            transform: translateY(-2px);
            box-shadow: 0 4px 12px rgba(0,0,0,0.2);
        }
        
        .company-card.status-green { background: #d4f4dd; }
        .company-card.status-orange { background: #fff3cd; }
        .company-card.status-red { background: #f8d7da; }
        
        body.dark .company-card.status-green { background: #1a4d2e; }
        body.dark .company-card.status-orange { background: #4d3800; }
        body.dark .company-card.status-red { background: #4d1a1f; }
        
        .company-header { 
            display: flex; 
            justify-content: space-between; 
            align-items: center; 
            margin-bottom: 12px; 
        }
        
        .company-name {
            font-size: 1.1em;
            font-weight: bold;
            color: #333;
            user-select: none;
        }
        
        .agent-status { 
            padding: 4px 10px; 
            border-radius: 12px; 
            font-size: 0.8em; 
            font-weight: 500;
        }
        
        .agent-status.running { background: rgba(40, 167, 69, 0.2); color: #155724; }
        .agent-status.expired { background: rgba(255, 152, 0, 0.2); color: #856404; }
        body.dark .agent-status.running { background: rgba(40, 167, 69, 0.3); color: #4ade80; }
        body.dark .agent-status.expired { background: rgba(255, 152, 0, 0.3); color: #fbbf24; }
        
        .stats { display: flex; gap: 15px; flex-wrap: wrap; }
        .stat { display: flex; align-items: center; gap: 6px; }
        .stat-value { font-size: 1.3em; font-weight: bold; }
        .stat-label { color: #666; font-size: 0.85em; }
        
        .stat.up .stat-value { color: #28a745; }
        .stat.down .stat-value { color: #dc3545; }
        .stat.unknown .stat-value { color: #ffc107; }
        
        body.dark .stat.up .stat-value { color: #4ade80; }
        body.dark .stat.down .stat-value { color: #f87171; }
        body.dark .stat.unknown .stat-value { color: #fbbf24; }
        
        .last-seen { color: #666; font-size: 0.85em; margin-top: 8px; }
        .last-seen.warning { color: #ff9800; font-weight: 500; }
        
        a { color: #007bff; text-decoration: none; }
        a:hover { text-decoration: underline; }
        
        #companies.lines .company-card { padding: 10px 15px; }
        #companies.lines .company-name { font-size: 1em; }
        #companies.lines .stats { gap: 10px; }
        #companies.lines .stat-value { font-size: 1.1em; }
        #companies.lines .last-seen { margin-top: 5px; font-size: 0.8em; }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>🖥️ Monitoring Dashboard</h1>
            <div class="controls">
                <div class="control-group">
                    <label>Layout:</label>
                    <button onclick="setLayout('flow')" id="btn-flow" class="active">Flow</button>
                    <button onclick="setLayout('lines')" id="btn-lines">Lines</button>
                </div>
                <div class="control-group">
                    <label>Theme:</label>
                    <button onclick="setTheme('light')" id="btn-light" class="active">Light</button>
                    <button onclick="setTheme('dark')" id="btn-dark">Dark</button>
                </div>
            </div>
        </div>
        <div id="companies" class="flow">{companies}</div>
    </div>
    <script>
        const savedLayout = localStorage.getItem('layout') || 'flow';
        const savedTheme = localStorage.getItem('theme') || 'light';
        setLayout(savedLayout);
        setTheme(savedTheme);
        
        function setLayout(layout) {
            const companies = document.getElementById('companies');
            companies.className = layout;
            
            document.getElementById('btn-flow').classList.toggle('active', layout === 'flow');
            document.getElementById('btn-lines').classList.toggle('active', layout === 'lines');
            
            localStorage.setItem('layout', layout);
        }
        
        function setTheme(theme) {
            document.body.className = theme === 'dark' ? 'dark' : '';
            
            document.getElementById('btn-light').classList.toggle('active', theme === 'light');
            document.getElementById('btn-dark').classList.toggle('active', theme === 'dark');
            
            localStorage.setItem('theme', theme);
        }
        
        const evtSource = new EventSource('/events');
        evtSource.onmessage = (e) => {
            const data = JSON.parse(e.data);
            if (JSON.stringify(data) !== localStorage.getItem('lastData')) {
                localStorage.setItem('lastData', JSON.stringify(data));
                location.reload();
            }
        };
    </script>
</body>
</html>"#;

const COMPANY_TEMPLATE: &str = r#"<!DOCTYPE html>
<html>
<head>
    <title>{company_id} - Resources</title>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }

        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
            background: #f5f5f5;
            padding: 20px;
            transition: background 0.3s;
        }

        body.dark { background: #1a1a1a; }
        body.dark h1 { color: #e0e0e0; }
        body.dark .info-text { color: #aaa !important; }
        body.dark .back-link { color: #6ab7ff; }
        body.dark .resource { background: #2a2a2a; }
        body.dark .resource-name { color: #e0e0e0; }
        body.dark .resource-details { color: #aaa; }
        body.dark .label { color: #ccc; }
        body.dark .controls { background: #2a2a2a; border-color: #3a3a3a; }
        body.dark .controls button { background: #3a3a3a; color: #e0e0e0; border-color: #4a4a4a; }
        body.dark .controls button.active { background: #4a90e2; }

        .container { max-width: 1200px; margin: 0 auto; }

        .header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 20px;
            flex-wrap: wrap;
            gap: 15px;
        }

        .header-left { display: flex; flex-direction: column; gap: 10px; }

        h1 { margin: 0; color: #333; }

        .controls {
            display: flex;
            gap: 15px;
            padding: 10px 15px;
            background: white;
            border-radius: 8px;
            border: 1px solid #ddd;
            box-shadow: 0 2px 4px rgba(0,0,0,0.1);
        }

        .control-group {
            display: flex;
            gap: 5px;
            align-items: center;
        }

        .control-group label {
            font-size: 0.85em;
            color: #666;
            margin-right: 5px;
        }

        body.dark .control-group label { color: #aaa; }

        .controls button {
            padding: 6px 12px;
            border: 1px solid #ddd;
            background: white;
            border-radius: 6px;
            cursor: pointer;
            font-size: 0.9em;
            transition: all 0.2s;
        }

        .controls button:hover { background: #f0f0f0; }
        .controls button.active { background: #007bff; color: white; border-color: #007bff; }
        body.dark .controls button:hover { background: #4a4a4a; }

        .back-link { display: inline-block; margin-bottom: 10px; color: #007bff; text-decoration: none; }
        .back-link:hover { text-decoration: underline; }

        .info-text { color: #666; margin-bottom: 20px; }

        .resource {
            background: white;
            padding: 15px 20px;
            margin-bottom: 10px;
            border-radius: 6px;
            border-left: 4px solid #ddd;
            transition: background 0.3s;
        }

        .resource.up { border-left-color: #28a745; }
        .resource.down { border-left-color: #dc3545; }
        .resource.degraded { border-left-color: #ffc107; }

        body.dark .resource.up { border-left-color: #4ade80; }
        body.dark .resource.down { border-left-color: #f87171; }
        body.dark .resource.degraded { border-left-color: #fbbf24; }

        .resource-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; }
        .resource-name { font-weight: bold; font-size: 1.1em; }

        .status-badge { padding: 4px 12px; border-radius: 12px; font-size: 0.85em; font-weight: 500; }
        .status-badge.up { background: #d4edda; color: #155724; }
        .status-badge.down { background: #f8d7da; color: #721c24; }
        .status-badge.degraded { background: #fff3cd; color: #856404; }

        body.dark .status-badge.up { background: rgba(40, 167, 69, 0.3); color: #4ade80; }
        body.dark .status-badge.down { background: rgba(220, 53, 69, 0.3); color: #f87171; }
        body.dark .status-badge.degraded { background: rgba(255, 193, 7, 0.3); color: #fbbf24; }

        .resource-details { display: grid; grid-template-columns: auto 1fr; gap: 8px; color: #666; font-size: 0.9em; }
        .label { font-weight: 500; color: #333; }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <div class="header-left">
                <a href="/" class="back-link">← Back to Dashboard</a>
                <h1>{company_id}</h1>
                <p class="info-text">{resource_count} resources monitored</p>
            </div>
            <div class="controls">
                <div class="control-group">
                    <label>Theme:</label>
                    <button onclick="setTheme('light')" id="btn-light" class="active">Light</button>
                    <button onclick="setTheme('dark')" id="btn-dark">Dark</button>
                </div>
            </div>
        </div>
        {resources}
    </div>
    <script>
        // Load saved theme from localStorage
        const savedTheme = localStorage.getItem('theme') || 'light';
        setTheme(savedTheme);

        function setTheme(theme) {
            document.body.className = theme === 'dark' ? 'dark' : '';

            document.getElementById('btn-light').classList.toggle('active', theme === 'light');
            document.getElementById('btn-dark').classList.toggle('active', theme === 'dark');

            localStorage.setItem('theme', theme);
        }
    </script>
</body>
</html>"#;
