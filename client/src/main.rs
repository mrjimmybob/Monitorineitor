// Cargo.toml dependencies needed:
// [dependencies]
// tokio = { version = "1", features = ["full"] }
// serde = { version = "1", features = ["derive"] }
// toml = "0.8"
// reqwest = { version = "0.11", features = ["json"] }
// notify = "6"
// chrono = "0.4"
// hostname = "0.3"

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::time;
use serde::{Deserialize, Serialize};
use notify::{Watcher, RecursiveMode, Event};
use chrono::Utc;

const CONFIG_FILE: &str = "monitor_client.toml";
const DEFAULT_POLL_INTERVAL: u64 = 60;
const DEFAULT_API_ENDPOINT: &str = "https://192.168.1.226/api/status";

#[derive(Debug, Clone, Deserialize)]
struct Config {
    #[serde(default)]
    agent: AgentConfig,
    #[serde(default)]
    resources: Vec<Resource>,
}

#[derive(Debug, Clone, Deserialize)]
struct AgentConfig {
    #[serde(default = "default_company_id")]
    company_id: String,
    #[serde(default = "default_api_endpoint")]
    api_endpoint: String,
    #[serde(default = "default_api_key")]
    api_key: String,
    #[serde(default = "default_poll_interval")]
    poll_interval: u64,
    #[serde(default)]
    expire_timeout: u64,
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            company_id: default_company_id(),
            api_endpoint: default_api_endpoint(),
            api_key: default_api_key(),
            poll_interval: default_poll_interval(),
            expire_timeout: default_poll_interval() * 3,
        }
    }
}

fn default_company_id() -> String { hostname::get().unwrap_or_default().to_string_lossy().to_string() }
fn default_api_endpoint() -> String { DEFAULT_API_ENDPOINT.to_string() }
fn default_api_key() -> String { "default-key".to_string() }
fn default_poll_interval() -> u64 { DEFAULT_POLL_INTERVAL }

#[derive(Debug, Clone, Deserialize)]
struct Resource {
    name: String,
    #[serde(rename = "type")]
    resource_type: String,
    target: String,
    #[serde(default = "default_timeout")]
    timeout: u64,
}

fn default_timeout() -> u64 { 5 }

#[derive(Debug, Serialize)]
struct StatusReport {
    company_id: String,
    timestamp: String,
    agent_status: String,
    expire_timeout: u64,
    resources: Vec<ResourceStatus>,
}

#[derive(Debug, Serialize)]
struct ResourceStatus {
    name: String,
    resource_type: String,
    target: String,
    status: String,
    message: String,
    response_time_ms: Option<u64>,
}

fn load_config() -> Config {
    if Path::new(CONFIG_FILE).exists() {
        match fs::read_to_string(CONFIG_FILE) {
            Ok(content) => {
                match toml::from_str::<Config>(&content) {
                    Ok(mut config) => {
                        // Set expire_timeout default if not provided
                        if config.agent.expire_timeout == 0 {
                            config.agent.expire_timeout = config.agent.poll_interval * 3;
                        }
                        println!("Loaded config from {}", CONFIG_FILE);
                        config
                    }
                    Err(e) => {
                        eprintln!("Error parsing config: {}. Using defaults.", e);
                        Config::default()
                    }
                }
            }
            Err(e) => {
                eprintln!("Error reading config: {}. Using defaults.", e);
                Config::default()
            }
        }
    } else {
        println!("No config file found. Using defaults (reporting self-status only).");
        Config::default()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            agent: AgentConfig::default(),
            resources: vec![],
        }
    }
}

async fn check_ping(target: &str, timeout: u64) -> ResourceStatus {
    let start = std::time::Instant::now();
    
    #[cfg(target_os = "windows")]
    let output = tokio::process::Command::new("ping")
        .args(&["-n", "1", "-w", &(timeout * 1000).to_string(), target])
        .output()
        .await;
    
    #[cfg(not(target_os = "windows"))]
    let output = tokio::process::Command::new("ping")
        .args(&["-c", "1", "-W", &timeout.to_string(), target])
        .output()
        .await;
    
    let elapsed = start.elapsed().as_millis() as u64;
    
    match output {
        Ok(result) if result.status.success() => {
            ResourceStatus {
                name: target.to_string(),
                resource_type: "ping".to_string(),
                target: target.to_string(),
                status: "up".to_string(),
                message: "Ping successful".to_string(),
                response_time_ms: Some(elapsed),
            }
        }
        _ => {
            ResourceStatus {
                name: target.to_string(),
                resource_type: "ping".to_string(),
                target: target.to_string(),
                status: "down".to_string(),
                message: "Ping failed or timed out".to_string(),
                response_time_ms: None,
            }
        }
    }
}

async fn check_http(target: &str, timeout: u64) -> ResourceStatus {
    let start = std::time::Instant::now();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout))
        .build()
        .unwrap();
    
    match client.get(target).send().await {
        Ok(response) => {
            let elapsed = start.elapsed().as_millis() as u64;
            let status_code = response.status().as_u16();
            
            if response.status().is_success() {
                ResourceStatus {
                    name: target.to_string(),
                    resource_type: "http".to_string(),
                    target: target.to_string(),
                    status: "up".to_string(),
                    message: format!("HTTP {} OK", status_code),
                    response_time_ms: Some(elapsed),
                }
            } else {
                ResourceStatus {
                    name: target.to_string(),
                    resource_type: "http".to_string(),
                    target: target.to_string(),
                    status: "degraded".to_string(),
                    message: format!("HTTP {}", status_code),
                    response_time_ms: Some(elapsed),
                }
            }
        }
        Err(e) => {
            ResourceStatus {
                name: target.to_string(),
                resource_type: "http".to_string(),
                target: target.to_string(),
                status: "down".to_string(),
                message: format!("Connection failed: {}", e),
                response_time_ms: None,
            }
        }
    }
}

async fn check_tcp(target: &str, timeout: u64) -> ResourceStatus {
    let start = std::time::Instant::now();
    
    match tokio::time::timeout(
        Duration::from_secs(timeout),
        tokio::net::TcpStream::connect(target)
    ).await {
        Ok(Ok(_)) => {
            let elapsed = start.elapsed().as_millis() as u64;
            ResourceStatus {
                name: target.to_string(),
                resource_type: "tcp".to_string(),
                target: target.to_string(),
                status: "up".to_string(),
                message: "TCP connection successful".to_string(),
                response_time_ms: Some(elapsed),
            }
        }
        _ => {
            ResourceStatus {
                name: target.to_string(),
                resource_type: "tcp".to_string(),
                target: target.to_string(),
                status: "down".to_string(),
                message: "TCP connection failed or timed out".to_string(),
                response_time_ms: None,
            }
        }
    }
}

async fn check_resource(resource: &Resource) -> ResourceStatus {
    match resource.resource_type.as_str() {
        "ping" => check_ping(&resource.target, resource.timeout).await,
        "http" | "https" => check_http(&resource.target, resource.timeout).await,
        "tcp" => check_tcp(&resource.target, resource.timeout).await,
        _ => ResourceStatus {
            name: resource.name.clone(),
            resource_type: resource.resource_type.clone(),
            target: resource.target.clone(),
            status: "unknown".to_string(),
            message: format!("Unknown resource type: {}", resource.resource_type),
            response_time_ms: None,
        }
    }
}

async fn poll_and_report(config: &Config) {
    let mut resource_statuses = Vec::new();
    
    for resource in &config.resources {
        let status = check_resource(resource).await;
        println!("  {} [{}]: {}", resource.name, resource.resource_type, status.status);
        resource_statuses.push(status);
    }
    
    let report = StatusReport {
        company_id: config.agent.company_id.clone(),
        timestamp: Utc::now().to_rfc3339(),
        agent_status: "running".to_string(),
        expire_timeout: config.agent.expire_timeout,
        resources: resource_statuses,
    };
    
    let client = reqwest::Client::new();
    match client.post(&config.agent.api_endpoint)
        .header("Authorization", format!("Bearer {}", config.agent.api_key))
        .json(&report)
        .send()
        .await
    {
        Ok(response) => {
            if response.status().is_success() {
                println!("✓ Report sent successfully to VPS");
            } else {
                eprintln!("✗ API returned status: {}", response.status());
            }
        }
        Err(e) => {
            eprintln!("✗ Failed to send report: {}", e);
        }
    }
}

#[tokio::main]
async fn main() {
    println!("Starting monitoring client...");
    
    let config = Arc::new(RwLock::new(load_config()));
    
    // Config file watcher
    let config_clone = Arc::clone(&config);
    tokio::spawn(async move {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        
        let mut watcher = notify::recommended_watcher(move |res: Result<Event, notify::Error>| {
            if let Ok(_event) = res {
                let _ = tx.blocking_send(());
            }
        }).unwrap();
        
        let _ = watcher.watch(Path::new(CONFIG_FILE), RecursiveMode::NonRecursive);
        
        while let Some(_) = rx.recv().await {
            tokio::time::sleep(Duration::from_millis(500)).await;
            println!("\n⟳ Config file changed, reloading...");
            let new_config = load_config();
            *config_clone.write().await = new_config;
        }
    });
    
    // Main polling loop
    loop {
        let current_config = config.read().await.clone();
        println!("\n→ Polling resources for company: {}", current_config.agent.company_id);
        
        poll_and_report(&current_config).await;
        
        let interval = current_config.agent.poll_interval;
        println!("⏱ Waiting {} seconds until next poll...\n", interval);
        time::sleep(Duration::from_secs(interval)).await;
    }
}