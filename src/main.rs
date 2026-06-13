mod handlers;
mod models;
mod queue;
mod smtp;
mod storage;
mod templates;

use crate::handlers::{
    dead_letters::{list_dead_letters, retry_dead_letter},
    mails::{create_mail, get_mail, list_mails},
    stats::get_stats,
    templates::{create_template, delete_template, list_templates, update_template},
    AuthMiddleware,
};
use crate::models::AppConfig;
use crate::queue::MailQueue;
use crate::smtp::SmtpClient;
use crate::storage::Storage;
use crate::templates::TemplateEngine;
use actix_web::{web, App, HttpServer};
use anyhow::{Context, Result};

use rand::Rng;
use std::env;
use std::sync::Arc;
use tracing::{error, info, warn};

fn load_config() -> Result<AppConfig> {
    let worker_count = env::var("WORKER_COUNT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);

    let high_priority_worker_count = env::var("HIGH_PRIORITY_WORKER_COUNT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2);

    let high_priority_worker_count = high_priority_worker_count.min(worker_count);

    let api_key = env::var("API_KEY").unwrap_or_else(|_| {
        let key: String = rand::thread_rng()
            .sample_iter(&rand::distributions::Alphanumeric)
            .take(32)
            .map(char::from)
            .collect();
        warn!("API_KEY not set, generated temporary key: {}", key);
        key
    });

    let port = env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8080);

    let max_queue_size = env::var("MAX_QUEUE_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10000);

    Ok(AppConfig {
        smtp_host: env::var("SMTP_HOST").unwrap_or_default(),
        smtp_port: env::var("SMTP_PORT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(587),
        smtp_username: env::var("SMTP_USERNAME").unwrap_or_default(),
        smtp_password: env::var("SMTP_PASSWORD").unwrap_or_default(),
        smtp_from: env::var("SMTP_FROM").unwrap_or_default(),
        worker_count,
        high_priority_worker_count,
        max_queue_size,
        api_key,
        port,
    })
}

fn start_monitoring(queue: Arc<MailQueue>) {
    tokio::spawn(async move {
        let mut consecutive_idle_minutes = 0;
        let mut consecutive_zero_success_minutes = 0;

        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;

            let (high_len, normal_len, low_len) = queue.get_queue_lengths().await;
            let total_pending = high_len + normal_len + low_len;
            let utilizations = queue.get_worker_utilization().await;
            let dead_growth = queue.get_and_reset_dead_growth().await;
            let stats = queue.get_stats().await;

            info!(
                "Queue metrics - pending: {} (high: {}, normal: {}, low: {}), dead: {}, dead_growth: {}",
                total_pending, high_len, normal_len, low_len, stats.dead, dead_growth
            );

            for (i, util) in utilizations.iter().enumerate() {
                info!("Worker {} utilization: {:.1}%", i, util * 100.0);
            }

            let avg_util: f64 = if utilizations.is_empty() {
                0.0
            } else {
                utilizations.iter().sum::<f64>() / utilizations.len() as f64
            };

            if total_pending == 0 && avg_util < 0.01 {
                consecutive_idle_minutes += 1;
                if consecutive_idle_minutes >= 5 {
                    info!("ALERT: All workers have been idle for 5 consecutive minutes");
                    consecutive_idle_minutes = 0;
                }
            } else {
                consecutive_idle_minutes = 0;
            }

            let recent_minute = queue.get_recent_send_results_last_minute().await;

            if !recent_minute.is_empty() {
                let success_count = recent_minute.iter().filter(|(_, ok)| *ok).count();
                if success_count == 0 {
                    consecutive_zero_success_minutes += 1;
                    if consecutive_zero_success_minutes >= 5 {
                        error!("ALERT: All mails have failed for 5 consecutive minutes (success rate = 0%)");
                        consecutive_zero_success_minutes = 0;
                    }
                } else {
                    consecutive_zero_success_minutes = 0;
                }
            }

            queue.reset_worker_stats().await;
        }
    });
}

#[actix_web::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let config = load_config().context("Failed to load configuration")?;

    info!("Starting mail queue service...");
    info!("Listening on port: {}", config.port);
    info!("Worker count: {}", config.worker_count);
    info!(
        "High priority worker count: {}",
        config.high_priority_worker_count
    );
    info!("Max queue size: {}", config.max_queue_size);

    let smtp_client = SmtpClient::new(config.clone())?;
    info!("SMTP configuration: {}", smtp_client.masked_config());

    let storage = Storage::new();
    let template_engine = Arc::new(TemplateEngine::new()?);

    let queue = Arc::new(MailQueue::new(config.clone(), storage, smtp_client));
    let loaded_count = queue.load_from_storage().await?;
    info!("Loaded {} mails from storage", loaded_count);

    let current_queue_size = queue.current_queue_size().await;
    info!("Current queue length: {}", current_queue_size);

    queue.start_workers();
    start_monitoring(queue.clone());

    let queue_clone = queue.clone();
    let template_engine_clone = template_engine.clone();
    let config_clone = config.clone();

    info!("Starting HTTP server on port {}", config.port);

    HttpServer::new(move || {
        App::new()
            .wrap(AuthMiddleware::new(config_clone.api_key.clone()))
            .app_data(web::PayloadConfig::new(30 * 1024 * 1024))
            .app_data(web::Data::new(queue_clone.clone()))
            .app_data(web::Data::new(template_engine_clone.clone()))
            .route("/api/mails", web::post().to(create_mail))
            .route("/api/mails", web::get().to(list_mails))
            .route("/api/mails/{id}", web::get().to(get_mail))
            .route("/api/dead-letters", web::get().to(list_dead_letters))
            .route("/api/dead-letters/{id}/retry", web::post().to(retry_dead_letter))
            .route("/api/stats", web::get().to(get_stats))
            .route("/api/templates", web::get().to(list_templates))
            .route("/api/templates", web::post().to(create_template))
            .route("/api/templates/{id}", web::put().to(update_template))
            .route("/api/templates/{id}", web::delete().to(delete_template))
    })
    .bind(("0.0.0.0", config.port))?
    .run()
    .await?;

    Ok(())
}
