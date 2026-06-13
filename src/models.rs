use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "lowercase")]
pub enum MailStatus {
    Pending,
    Sending,
    Retrying,
    Sent,
    Failed,
    Dead,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Priority {
    Low,
    Normal,
    High,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attachment {
    pub filename: String,
    pub content_type: String,
    pub content_base64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MailBody {
    pub content_type: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Mail {
    pub mail_id: Uuid,
    pub to: Vec<String>,
    pub subject: String,
    pub body: MailBody,
    pub priority: Priority,
    pub attachments: Vec<Attachment>,
    pub template_id: Option<String>,
    pub variables: Option<HashMap<String, String>>,
    pub status: MailStatus,
    pub retry_count: u32,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub sent_at: Option<DateTime<Utc>>,
    pub next_retry_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateMailRequest {
    pub to: Vec<String>,
    pub subject: String,
    pub body: MailBody,
    pub priority: Option<Priority>,
    pub attachments: Option<Vec<Attachment>>,
    pub template_id: Option<String>,
    pub variables: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateMailResponse {
    pub mail_id: Uuid,
    pub status: MailStatus,
    pub queued_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Template {
    pub id: String,
    pub name: String,
    pub subject_template: String,
    pub body_template: String,
    pub variables_schema: Option<HashMap<String, String>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTemplateRequest {
    pub name: String,
    pub subject_template: String,
    pub body_template: String,
    pub variables_schema: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateTemplateRequest {
    pub name: Option<String>,
    pub subject_template: Option<String>,
    pub body_template: Option<String>,
    pub variables_schema: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatsResponse {
    pub pending: usize,
    pub sending: usize,
    pub retrying: usize,
    pub sent: usize,
    pub failed: usize,
    pub dead: usize,
    pub total_sent: u64,
    pub total_failed: u64,
    pub total_dead: u64,
    pub success_rate_last_hour: f64,
    pub avg_delivery_delay_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaginatedResponse<T> {
    pub items: Vec<T>,
    pub page: u32,
    pub page_size: u32,
    pub total: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub smtp_host: String,
    pub smtp_port: u16,
    pub smtp_username: String,
    pub smtp_password: String,
    pub smtp_from: String,
    pub worker_count: usize,
    pub high_priority_worker_count: usize,
    pub max_queue_size: usize,
    pub api_key: String,
    pub port: u16,
}

#[derive(Debug, Clone)]
pub struct WorkerStats {
    pub busy_time_ms: u64,
    pub total_time_ms: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("queue is full")]
    QueueFull,
    #[error("duplicate mail")]
    DuplicateMail,
    #[error("mail not found: {0}")]
    MailNotFound(Uuid),
    #[error("template not found: {0}")]
    TemplateNotFound(String),
    #[error("template in use: {0}")]
    TemplateInUse(String),
    #[error("invalid attachment: {0}")]
    InvalidAttachment(String),
    #[error("transient smtp error: {0}")]
    SmtpTransientError(String),
    #[error("permanent smtp error: {0}")]
    SmtpPermanentError(String),
    #[error("unauthorized")]
    Unauthorized,
    #[error("internal error: {0}")]
    Internal(String),
}

impl actix_web::ResponseError for AppError {
    fn status_code(&self) -> actix_web::http::StatusCode {
        match self {
            AppError::QueueFull => actix_web::http::StatusCode::SERVICE_UNAVAILABLE,
            AppError::DuplicateMail => actix_web::http::StatusCode::CONFLICT,
            AppError::MailNotFound(_) | AppError::TemplateNotFound(_) => {
                actix_web::http::StatusCode::NOT_FOUND
            }
            AppError::TemplateInUse(_) => actix_web::http::StatusCode::BAD_REQUEST,
            AppError::InvalidAttachment(_) => actix_web::http::StatusCode::BAD_REQUEST,
            AppError::SmtpTransientError(_) | AppError::SmtpPermanentError(_) => {
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
            }
            AppError::Unauthorized => actix_web::http::StatusCode::UNAUTHORIZED,
            AppError::Internal(_) => actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn error_response(&self) -> actix_web::HttpResponse {
        let mut builder = actix_web::HttpResponse::build(self.status_code());
        builder.insert_header((actix_web::http::header::CONTENT_TYPE, "application/json"));
        if let AppError::QueueFull = self {
            builder.insert_header((actix_web::http::header::RETRY_AFTER, "60"));
        }
        builder.json(serde_json::json!({
            "error": self.to_string()
        }))
    }
}
