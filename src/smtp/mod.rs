use crate::models::{AppConfig, Attachment, Mail, AppError};
use anyhow::{Context, Result};
use base64::Engine;
use lettre::message::{Attachment as LettreAttachment, MultiPart, SinglePart};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{Message, SmtpTransport, Transport};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

const MAX_SINGLE_ATTACHMENT_MB: usize = 10;
const MAX_TOTAL_ATTACHMENT_MB: usize = 25;

pub struct SmtpClient {
    config: AppConfig,
    transport: Arc<Mutex<SmtpTransport>>,
}

impl SmtpClient {
    pub fn new(config: AppConfig) -> Result<Self> {
        let transport = Self::build_transport(&config)?;
        Ok(Self {
            config,
            transport: Arc::new(Mutex::new(transport)),
        })
    }

    fn build_transport(config: &AppConfig) -> Result<SmtpTransport> {
        let creds = Credentials::new(
            config.smtp_username.clone(),
            config.smtp_password.clone(),
        );

        let transport = SmtpTransport::relay(&format!("{}:{}", config.smtp_host, config.smtp_port))
            .context("Failed to create SMTP relay")?
            .credentials(creds)
            .timeout(Some(Duration::from_secs(30)))
            .build();

        Ok(transport)
    }

    pub async fn reconnect(&self) -> Result<()> {
        let new_transport = Self::build_transport(&self.config)?;
        let mut guard = self.transport.lock().await;
        *guard = new_transport;
        info!("SMTP connection pool reconnected");
        Ok(())
    }

    pub fn validate_attachments(attachments: &[Attachment]) -> Result<(), AppError> {
        let mut total_size = 0usize;
        for att in attachments {
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(&att.content_base64)
                .map_err(|e| AppError::InvalidAttachment(format!("base64 decode error: {}", e)))?;
            let size = decoded.len();
            if size > MAX_SINGLE_ATTACHMENT_MB * 1024 * 1024 {
                return Err(AppError::InvalidAttachment(format!(
                    "attachment {} exceeds {}MB limit",
                    att.filename, MAX_SINGLE_ATTACHMENT_MB
                )));
            }
            total_size += size;
        }
        if total_size > MAX_TOTAL_ATTACHMENT_MB * 1024 * 1024 {
            return Err(AppError::InvalidAttachment(format!(
                "total attachments size exceeds {}MB limit",
                MAX_TOTAL_ATTACHMENT_MB
            )));
        }
        Ok(())
    }

    pub async fn send_mail(&self, mail: &Mail) -> Result<(), AppError> {
        let email = Self::build_email(mail, &self.config.smtp_from)
            .map_err(|e| AppError::Internal(format!("Failed to build email: {}", e)))?;

        let transport = self.transport.clone();
        let mail_id = mail.mail_id;

        let result = tokio::task::spawn_blocking(move || {
            let rt = tokio::runtime::Handle::current();
            rt.block_on(async move {
                let guard = transport.lock().await;
                guard.send(&email)
            })
        })
        .await
        .map_err(|e| AppError::Internal(format!("Task join error: {}", e)))?;

        match result {
            Ok(_) => {
                debug!("Mail {} sent successfully", mail_id);
                Ok(())
            }
            Err(e) => {
                let is_connection_error = e.to_string().to_lowercase().contains("connection")
                    || e.to_string().to_lowercase().contains("timed out")
                    || e.to_string().to_lowercase().contains("refused");

                if is_connection_error {
                    warn!(
                        "SMTP connection error for mail {}, triggering reconnect: {}",
                        mail_id, e
                    );
                    let _ = self.reconnect().await;
                }

                Err(AppError::SmtpError(e.to_string()))
            }
        }
    }

    fn build_email(mail: &Mail, smtp_from: &str) -> Result<Message> {
        let mut builder = Message::builder()
            .from(smtp_from.parse()?)
            .subject(&mail.subject);

        for to in &mail.to {
            builder = builder.to(to.parse()?);
        }

        let content_type = if mail.body.content_type.to_lowercase().contains("html") {
            "text/html; charset=utf-8"
        } else {
            "text/plain; charset=utf-8"
        };

        let mut multipart = MultiPart::alternative().singlepart(
            SinglePart::builder()
                .header(lettre::message::header::ContentType::parse(content_type)?)
                .body(mail.body.content.clone()),
        );

        for att in &mail.attachments {
            let decoded = base64::engine::general_purpose::STANDARD.decode(&att.content_base64)?;
            let content_type = if att.content_type.is_empty() {
                "application/octet-stream".to_string()
            } else {
                att.content_type.clone()
            };

            let attachment = LettreAttachment::new(att.filename.clone())
                .body(decoded, content_type.parse()?);
            multipart = multipart.singlepart(attachment);
        }

        let email = builder.multipart(multipart)?;
        Ok(email)
    }

    pub fn masked_config(&self) -> String {
        let password_len = self.config.smtp_password.len();
        let masked = if password_len <= 4 {
            "****".to_string()
        } else {
            format!(
                "{}****{}",
                &self.config.smtp_password[..2],
                &self.config.smtp_password[password_len - 2..]
            )
        };
        format!(
            "host={}:{}, user={}, password={}, from={}",
            self.config.smtp_host,
            self.config.smtp_port,
            self.config.smtp_username,
            masked,
            self.config.smtp_from
        )
    }
}
