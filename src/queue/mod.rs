use crate::models::{
    AppConfig, CreateMailRequest, Mail, MailBody, MailStatus, Priority, StatsResponse, WorkerStats,
    AppError,
};
use crate::smtp::SmtpClient;
use crate::storage::Storage;
use crate::templates::TemplateEngine;
use anyhow::Result;
use chrono::{Duration, Utc};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

const MAX_RETRIES: u32 = 5;
const DEDUP_WINDOW_SECONDS: i64 = 60;
const ERROR_TRUNCATE_LEN: usize = 500;

pub struct MailQueue {
    config: AppConfig,
    storage: Storage,
    smtp_client: Arc<SmtpClient>,

    all_mails: Arc<Mutex<HashMap<Uuid, Mail>>>,

    high_priority_queue: Arc<Mutex<VecDeque<Mail>>>,
    normal_queue: Arc<Mutex<VecDeque<Mail>>>,
    low_queue: Arc<Mutex<VecDeque<Mail>>>,

    sending: Arc<Mutex<HashSet<Uuid>>>,
    sent: Arc<Mutex<HashSet<Uuid>>>,
    dead_letters: Arc<Mutex<HashSet<Uuid>>>,

    dedup_map: Arc<Mutex<HashMap<String, VecDeque<chrono::DateTime<Utc>>>>>,

    notify_high: Arc<Notify>,
    notify_normal: Arc<Notify>,

    worker_stats: Arc<Mutex<Vec<WorkerStats>>>,

    total_sent: Arc<Mutex<u64>>,
    total_failed: Arc<Mutex<u64>>,
    total_dead: Arc<Mutex<u64>>,

    recent_send_results: Arc<Mutex<VecDeque<(chrono::DateTime<Utc>, bool)>>>,
    recent_delivery_delays: Arc<Mutex<VecDeque<i64>>>,

    last_dead_count: Arc<Mutex<usize>>,
}

impl MailQueue {
    pub fn new(config: AppConfig, storage: Storage, smtp_client: SmtpClient) -> Self {
        let worker_stats = (0..config.worker_count)
            .map(|_| WorkerStats {
                busy_time_ms: 0,
                total_time_ms: 0,
            })
            .collect();

        Self {
            config: config.clone(),
            storage,
            smtp_client: Arc::new(smtp_client),

            all_mails: Arc::new(Mutex::new(HashMap::new())),

            high_priority_queue: Arc::new(Mutex::new(VecDeque::new())),
            normal_queue: Arc::new(Mutex::new(VecDeque::new())),
            low_queue: Arc::new(Mutex::new(VecDeque::new())),

            sending: Arc::new(Mutex::new(HashSet::new())),
            sent: Arc::new(Mutex::new(HashSet::new())),
            dead_letters: Arc::new(Mutex::new(HashSet::new())),

            dedup_map: Arc::new(Mutex::new(HashMap::new())),

            notify_high: Arc::new(Notify::new()),
            notify_normal: Arc::new(Notify::new()),

            worker_stats: Arc::new(Mutex::new(worker_stats)),

            total_sent: Arc::new(Mutex::new(0)),
            total_failed: Arc::new(Mutex::new(0)),
            total_dead: Arc::new(Mutex::new(0)),

            recent_send_results: Arc::new(Mutex::new(VecDeque::new())),
            recent_delivery_delays: Arc::new(Mutex::new(VecDeque::new())),

            last_dead_count: Arc::new(Mutex::new(0)),
        }
    }

    pub async fn load_from_storage(&self) -> Result<usize> {
        let mails = self.storage.load_queue()?;
        let mut all_mails_map = HashMap::new();
        let mut count = 0;

        for mail in mails {
            all_mails_map.insert(mail.mail_id, mail);
        }

        let mut sorted_mails: Vec<Mail> = all_mails_map.into_values().collect();
        sorted_mails.sort_by_key(|m| m.created_at);

        for mail in sorted_mails {
            self.update_mail_state(mail.clone()).await;
            if mail.status == MailStatus::Dead {
                self.dead_letters.lock().await.insert(mail.mail_id);
                *self.total_dead.lock().await += 1;
            } else if mail.status == MailStatus::Sent {
                self.sent.lock().await.insert(mail.mail_id);
                *self.total_sent.lock().await += 1;
            } else {
                self.enqueue_internal(mail).await?;
            }
            count += 1;
        }

        Ok(count)
    }

    async fn update_mail_state(&self, mail: Mail) {
        self.all_mails.lock().await.insert(mail.mail_id, mail);
    }

    pub async fn enqueue(
        &self,
        req: CreateMailRequest,
        template_engine: &TemplateEngine,
    ) -> Result<Mail, AppError> {
        let now = Utc::now();

        if let Some(attachments) = &req.attachments {
            SmtpClient::validate_attachments(attachments)?;
        }

        self.check_duplicate(&req.to, &req.subject, now).await?;

        let current_queue_size = self.current_queue_size().await;
        if current_queue_size >= self.config.max_queue_size {
            return Err(AppError::QueueFull);
        }

        let mut body = req.body.clone();
        let mut subject = req.subject.clone();

        if let Some(template_id) = &req.template_id {
            let template = template_engine.get_template(template_id)?;
            subject = TemplateEngine::render(&template.subject_template, &req.variables);
            let rendered_body =
                TemplateEngine::render(&template.body_template, &req.variables);
            body = MailBody {
                content_type: body.content_type,
                content: rendered_body,
            };
        }

        let mail = Mail {
            mail_id: Uuid::new_v4(),
            to: req.to.clone(),
            subject,
            body,
            priority: req.priority.unwrap_or(Priority::Normal),
            attachments: req.attachments.unwrap_or_default(),
            template_id: req.template_id.clone(),
            variables: req.variables.clone(),
            status: MailStatus::Pending,
            retry_count: 0,
            last_error: None,
            created_at: now,
            sent_at: None,
            next_retry_at: None,
        };

        self.storage
            .append_mail(&mail)
            .map_err(|e| AppError::Internal(e.to_string()))?;

        self.update_mail_state(mail.clone()).await;
        self.add_dedup_record(&req.to, &req.subject, now).await;
        self.enqueue_internal(mail.clone()).await?;

        Ok(mail)
    }

    async fn enqueue_internal(&self, mail: Mail) -> Result<(), AppError> {
        let notify = match mail.priority {
            Priority::High => {
                self.high_priority_queue.lock().await.push_back(mail);
                &self.notify_high
            }
            Priority::Normal => {
                self.normal_queue.lock().await.push_back(mail);
                &self.notify_normal
            }
            Priority::Low => {
                self.low_queue.lock().await.push_back(mail);
                &self.notify_normal
            }
        };
        notify.notify_one();
        Ok(())
    }

    async fn check_duplicate(
        &self,
        recipients: &[String],
        subject: &str,
        now: chrono::DateTime<Utc>,
    ) -> Result<(), AppError> {
        let mut dedup = self.dedup_map.lock().await;
        let cutoff = now - chrono::Duration::seconds(DEDUP_WINDOW_SECONDS);

        for recipient in recipients {
            let key = format!("{}:{}", recipient, subject);
            let entry = dedup.entry(key).or_insert_with(VecDeque::new);

            while let Some(&time) = entry.front() {
                if time < cutoff {
                    entry.pop_front();
                } else {
                    break;
                }
            }

            if !entry.is_empty() {
                return Err(AppError::DuplicateMail);
            }
        }
        Ok(())
    }

    async fn add_dedup_record(
        &self,
        recipients: &[String],
        subject: &str,
        now: chrono::DateTime<Utc>,
    ) {
        let mut dedup = self.dedup_map.lock().await;
        for recipient in recipients {
            let key = format!("{}:{}", recipient, subject);
            dedup.entry(key).or_insert_with(VecDeque::new).push_back(now);
        }
    }

    pub async fn current_queue_size(&self) -> usize {
        let high = self.high_priority_queue.lock().await.len();
        let normal = self.normal_queue.lock().await.len();
        let low = self.low_queue.lock().await.len();
        let sending = self.sending.lock().await.len();
        high + normal + low + sending
    }

    pub async fn get_mail(&self, id: Uuid) -> Option<Mail> {
        self.all_mails.lock().await.get(&id).cloned()
    }

    pub async fn list_mails(
        &self,
        status: Option<MailStatus>,
        page: u32,
        page_size: u32,
    ) -> (Vec<Mail>, usize) {
        let all = self.all_mails.lock().await;
        let mut all_mails: Vec<Mail> = all.values().cloned().collect();

        if let Some(s) = status {
            all_mails.retain(|m| m.status == s);
        }

        all_mails.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        let total = all_mails.len();

        let start = ((page - 1) * page_size) as usize;
        let items: Vec<Mail> = all_mails.into_iter().skip(start).take(page_size as usize).collect();

        (items, total)
    }

    pub async fn list_dead_letters(&self, page: u32, page_size: u32) -> (Vec<Mail>, usize) {
        let all = self.all_mails.lock().await;
        let mut all_mails: Vec<Mail> = all
            .values()
            .filter(|m| m.status == MailStatus::Dead)
            .cloned()
            .collect();
        all_mails.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        let total = all_mails.len();
        let start = ((page - 1) * page_size) as usize;
        let items: Vec<Mail> = all_mails.into_iter().skip(start).take(page_size as usize).collect();
        (items, total)
    }

    pub async fn retry_dead_letter(&self, id: Uuid) -> Result<(), AppError> {
        let mut all = self.all_mails.lock().await;
        let mut mail = all
            .get(&id)
            .cloned()
            .ok_or(AppError::MailNotFound(id))?;

        if mail.status != MailStatus::Dead {
            return Err(AppError::MailNotFound(id));
        }

        mail.status = MailStatus::Pending;
        mail.retry_count = 0;
        mail.last_error = None;
        mail.next_retry_at = None;

        all.insert(id, mail.clone());
        drop(all);

        self.dead_letters.lock().await.remove(&id);
        *self.total_dead.lock().await -= 1;

        self.storage
            .update_mail(&mail)
            .map_err(|e| AppError::Internal(e.to_string()))?;

        self.enqueue_internal(mail).await?;
        info!("Dead letter {} retried", id);
        Ok(())
    }

    pub async fn get_used_template_ids(&self) -> HashSet<String> {
        let all = self.all_mails.lock().await;
        let mut ids = HashSet::new();
        for m in all.values() {
            if m.status != MailStatus::Sent {
                if let Some(tid) = &m.template_id {
                    ids.insert(tid.clone());
                }
            }
        }
        ids
    }

    pub async fn get_stats(&self) -> StatsResponse {
        let all = self.all_mails.lock().await;
        let mut pending = 0;
        let mut sending = 0;
        let mut retrying = 0;
        let mut sent = 0;
        let mut dead = 0;

        for m in all.values() {
            match m.status {
                MailStatus::Pending => pending += 1,
                MailStatus::Sending => sending += 1,
                MailStatus::Retrying => retrying += 1,
                MailStatus::Sent => sent += 1,
                MailStatus::Failed => {}
                MailStatus::Dead => dead += 1,
            }
        }
        drop(all);

        let one_hour_ago = Utc::now() - Duration::hours(1);
        let results = self.recent_send_results.lock().await;
        let recent: Vec<_> = results
            .iter()
            .filter(|(t, _)| *t >= one_hour_ago)
            .collect();

        let success_rate = if recent.is_empty() {
            1.0
        } else {
            let success_count = recent.iter().filter(|(_, ok)| *ok).count();
            success_count as f64 / recent.len() as f64
        };

        let delays = self.recent_delivery_delays.lock().await;
        let avg_delay = if delays.is_empty() {
            0
        } else {
            delays.iter().sum::<i64>() / delays.len() as i64
        };

        StatsResponse {
            pending,
            sending,
            retrying,
            sent,
            failed: 0,
            dead,
            total_sent: *self.total_sent.lock().await,
            total_failed: *self.total_failed.lock().await,
            total_dead: *self.total_dead.lock().await,
            success_rate_last_hour: success_rate,
            avg_delivery_delay_ms: avg_delay,
        }
    }

    pub async fn get_worker_utilization(&self) -> Vec<f64> {
        let stats = self.worker_stats.lock().await;
        stats
            .iter()
            .map(|s| {
                if s.total_time_ms == 0 {
                    0.0
                } else {
                    s.busy_time_ms as f64 / s.total_time_ms as f64
                }
            })
            .collect()
    }

    pub async fn get_queue_lengths(&self) -> (usize, usize, usize) {
        (
            self.high_priority_queue.lock().await.len(),
            self.normal_queue.lock().await.len(),
            self.low_queue.lock().await.len(),
        )
    }

    pub async fn get_and_reset_dead_growth(&self) -> usize {
        let current = self.dead_letters.lock().await.len();
        let mut last = self.last_dead_count.lock().await;
        let growth = current.saturating_sub(*last);
        *last = current;
        growth
    }

    pub async fn reset_worker_stats(&self) {
        let mut stats = self.worker_stats.lock().await;
        for s in stats.iter_mut() {
            s.busy_time_ms = 0;
            s.total_time_ms = 0;
        }
    }

    pub async fn record_send_result(&self, success: bool, delay_ms: i64) {
        let now = Utc::now();
        let mut results = self.recent_send_results.lock().await;
        results.push_back((now, success));
        let cutoff = now - Duration::hours(1);
        while results.front().map_or(false, |(t, _)| *t < cutoff) {
            results.pop_front();
        }

        let mut delays = self.recent_delivery_delays.lock().await;
        delays.push_back(delay_ms);
        while delays.len() > 1000 {
            delays.pop_front();
        }
    }

    pub async fn get_recent_send_results_last_minute(
        &self,
    ) -> Vec<(chrono::DateTime<Utc>, bool)> {
        let one_minute_ago = Utc::now() - Duration::minutes(1);
        let results = self.recent_send_results.lock().await;
        results
            .iter()
            .filter(|(t, _)| *t >= one_minute_ago)
            .cloned()
            .collect()
    }

    pub fn start_workers(&self) {
        let high_count = self.config.high_priority_worker_count;
        let normal_count = self.config.worker_count.saturating_sub(high_count);

        info!(
            "Starting {} high-priority workers and {} normal workers",
            high_count, normal_count
        );

        for i in 0..high_count {
            self.spawn_worker(i, true);
        }

        for i in high_count..self.config.worker_count {
            self.spawn_worker(i, false);
        }
    }

    fn spawn_worker(&self, worker_id: usize, is_high_priority: bool) {
        let high_queue = self.high_priority_queue.clone();
        let normal_queue = self.normal_queue.clone();
        let low_queue = self.low_queue.clone();
        let sending = self.sending.clone();
        let sent = self.sent.clone();
        let dead_letters = self.dead_letters.clone();
        let smtp_client = self.smtp_client.clone();
        let notify_high = self.notify_high.clone();
        let notify_normal = self.notify_normal.clone();
        let worker_stats = self.worker_stats.clone();
        let storage = self.storage.clone();
        let recent_send_results = self.recent_send_results.clone();
        let recent_delivery_delays = self.recent_delivery_delays.clone();
        let all_mails_clone = self.all_mails.clone();
        let total_sent_clone = self.total_sent.clone();
        let total_failed_clone = self.total_failed.clone();
        let total_dead_clone = self.total_dead.clone();

        tokio::spawn(async move {
            loop {
                let cycle_start = std::time::Instant::now();
                let mut busy_start: Option<std::time::Instant> = None;

                let mail_opt = if is_high_priority {
                    Self::pop_high_priority(&high_queue, &notify_high).await
                } else {
                    Self::pop_normal_or_low(&normal_queue, &low_queue, &notify_normal).await
                };

                if let Some(mut mail) = mail_opt {
                    busy_start = Some(std::time::Instant::now());

                    mail.status = MailStatus::Sending;
                    sending.lock().await.insert(mail.mail_id);
                    all_mails_clone.lock().await.insert(mail.mail_id, mail.clone());
                    let _ = storage.update_mail(&mail);

                    debug!("Worker {} processing mail {}", worker_id, mail.mail_id);

                    let send_start = Utc::now();
                    let result = smtp_client.send_mail(&mail).await;
                    let send_duration = (Utc::now() - send_start).num_milliseconds();

                    match result {
                        Ok(_) => {
                            mail.status = MailStatus::Sent;
                            mail.sent_at = Some(Utc::now());
                            let delay = (Utc::now() - mail.created_at).num_milliseconds();

                            sent.lock().await.insert(mail.mail_id);
                            *total_sent_clone.lock().await += 1;
                            all_mails_clone.lock().await.insert(mail.mail_id, mail.clone());

                            let mut results = recent_send_results.lock().await;
                            results.push_back((Utc::now(), true));
                            let cutoff = Utc::now() - Duration::hours(1);
                            while results.front().map_or(false, |(t, _)| *t < cutoff) {
                                results.pop_front();
                            }

                            let mut delays = recent_delivery_delays.lock().await;
                            delays.push_back(delay);
                            while delays.len() > 1000 {
                                delays.pop_front();
                            }

                            info!(
                                "Mail {} sent successfully in {}ms",
                                mail.mail_id, send_duration
                            );
                        }
                        Err(e) => {
                            let error_msg = e.to_string();
                            let truncated_error = if error_msg.len() > ERROR_TRUNCATE_LEN {
                                error_msg[..ERROR_TRUNCATE_LEN].to_string()
                            } else {
                                error_msg
                            };

                            mail.last_error = Some(truncated_error);
                            mail.retry_count += 1;

                            let is_permanent = matches!(e, AppError::SmtpPermanentError(_));

                            if is_permanent || mail.retry_count >= MAX_RETRIES {
                                mail.status = MailStatus::Dead;
                                dead_letters.lock().await.insert(mail.mail_id);
                                *total_dead_clone.lock().await += 1;
                                *total_failed_clone.lock().await += 1;
                                all_mails_clone.lock().await.insert(mail.mail_id, mail.clone());
                                error!(
                                    "Mail {} failed {} (retry {}/{}), moved to dead letter: {}",
                                    mail.mail_id,
                                    if is_permanent { "permanently" } else { "after" },
                                    mail.retry_count,
                                    MAX_RETRIES,
                                    mail.last_error.as_deref().unwrap_or("unknown")
                                );
                            } else {
                                let backoff_seconds = match mail.retry_count {
                                    1 => 30,
                                    2 => 120,
                                    3 => 600,
                                    _ => {
                                        let base = 30u64;
                                        let multiplier = 2u64.saturating_pow(mail.retry_count - 1);
                                        std::cmp::min(base.saturating_mul(multiplier), 3600)
                                    }
                                } as i64;

                                mail.next_retry_at =
                                    Some(Utc::now() + Duration::seconds(backoff_seconds));
                                mail.status = MailStatus::Retrying;
                                all_mails_clone.lock().await.insert(mail.mail_id, mail.clone());

                                warn!(
                                    "Mail {} failed transiently (retry {}/{}), retrying in {}s: {}",
                                    mail.mail_id,
                                    mail.retry_count,
                                    MAX_RETRIES,
                                    backoff_seconds,
                                    mail.last_error.as_deref().unwrap_or("unknown")
                                );

                                sending.lock().await.remove(&mail.mail_id);
                                let _ = storage.update_mail(&mail);

                                tokio::time::sleep(std::time::Duration::from_secs(
                                    backoff_seconds as u64,
                                ))
                                .await;

                                mail.status = MailStatus::Pending;
                                all_mails_clone.lock().await.insert(mail.mail_id, mail.clone());
                                let _ = storage.update_mail(&mail);

                                let notify = match mail.priority {
                                    Priority::High => {
                                        high_queue.lock().await.push_back(mail.clone());
                                        &notify_high
                                    }
                                    Priority::Normal => {
                                        normal_queue.lock().await.push_back(mail.clone());
                                        &notify_normal
                                    }
                                    Priority::Low => {
                                        low_queue.lock().await.push_back(mail.clone());
                                        &notify_normal
                                    }
                                };
                                notify.notify_one();
                            }
                        }
                    }

                    sending.lock().await.remove(&mail.mail_id);
                    let _ = storage.update_mail(&mail);
                    all_mails_clone.lock().await.insert(mail.mail_id, mail.clone());
                } else {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }

                let cycle_duration = cycle_start.elapsed();
                let busy_duration = busy_start.map_or(0, |t| t.elapsed().as_millis() as u64);

                let mut stats = worker_stats.lock().await;
                if let Some(stat) = stats.get_mut(worker_id) {
                    stat.total_time_ms += cycle_duration.as_millis() as u64;
                    stat.busy_time_ms += busy_duration;
                }
            }
        });
    }

    async fn pop_high_priority(
        high_queue: &Arc<Mutex<VecDeque<Mail>>>,
        notify: &Arc<Notify>,
    ) -> Option<Mail> {
        let now = Utc::now();
        let mut q = high_queue.lock().await;

        for i in 0..q.len() {
            if let Some(mail) = q.get(i) {
                if mail.next_retry_at.map_or(true, |t| t <= now) {
                    return q.remove(i);
                }
            }
        }

        drop(q);
        notify.notified().await;
        None
    }

    async fn pop_normal_or_low(
        normal_queue: &Arc<Mutex<VecDeque<Mail>>>,
        low_queue: &Arc<Mutex<VecDeque<Mail>>>,
        notify: &Arc<Notify>,
    ) -> Option<Mail> {
        let now = Utc::now();

        let mut normal = normal_queue.lock().await;
        for i in 0..normal.len() {
            if let Some(mail) = normal.get(i) {
                if mail.next_retry_at.map_or(true, |t| t <= now) {
                    return normal.remove(i);
                }
            }
        }
        drop(normal);

        let mut low = low_queue.lock().await;
        for i in 0..low.len() {
            if let Some(mail) = low.get(i) {
                if mail.next_retry_at.map_or(true, |t| t <= now) {
                    return low.remove(i);
                }
            }
        }
        drop(low);

        notify.notified().await;
        None
    }
}
