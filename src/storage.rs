use crate::models::{Mail, MailStatus};
use anyhow::{Context, Result};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use tracing::{info, warn};

const QUEUE_FILE: &str = "./data/queue.jsonl";

#[derive(Clone)]
pub struct Storage {
    file_path: String,
}

impl Storage {
    pub fn new() -> Self {
        Self {
            file_path: QUEUE_FILE.to_string(),
        }
    }

    pub fn load_queue(&self) -> Result<Vec<Mail>> {
        let path = Path::new(&self.file_path);
        if !path.exists() {
            info!("No queue file found, starting with empty queue");
            return Ok(Vec::new());
        }

        let file = File::open(path).context("Failed to open queue file")?;
        let reader = BufReader::new(file);
        let mut mails = Vec::new();

        for (line_num, line) in reader.lines().enumerate() {
            let line = line.with_context(|| format!("Failed to read line {}", line_num))?;
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str::<Mail>(&line) {
                Ok(mut mail) => {
                    if mail.status == MailStatus::Sending {
                        mail.status = MailStatus::Pending;
                    }
                    if mail.status != MailStatus::Sent && mail.status != MailStatus::Dead {
                        mails.push(mail);
                    }
                }
                Err(e) => {
                    warn!("Failed to parse line {}: {}", line_num, e);
                }
            }
        }

        mails.sort_by_key(|m| m.created_at);
        info!("Loaded {} mails from queue file", mails.len());
        Ok(mails)
    }

    pub fn append_mail(&self, mail: &Mail) -> Result<()> {
        let path = Path::new(&self.file_path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).context("Failed to create data directory")?;
        }

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .context("Failed to open queue file for appending")?;

        let json = serde_json::to_string(mail).context("Failed to serialize mail")?;
        writeln!(file, "{}", json).context("Failed to write to queue file")?;
        file.flush().context("Failed to flush queue file")?;

        Ok(())
    }

    pub fn update_mail(&self, mail: &Mail) -> Result<()> {
        self.append_mail(mail)
    }

    pub fn rewrite_queue(&self, mails: &[Mail]) -> Result<()> {
        let path = Path::new(&self.file_path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).context("Failed to create data directory")?;
        }

        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)
            .context("Failed to open queue file for writing")?;

        for mail in mails {
            let json = serde_json::to_string(mail).context("Failed to serialize mail")?;
            writeln!(file, "{}", json).context("Failed to write to queue file")?;
        }
        file.flush().context("Failed to flush queue file")?;

        Ok(())
    }
}

impl Default for Storage {
    fn default() -> Self {
        Self::new()
    }
}
