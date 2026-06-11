use crate::models::{AppError, CreateTemplateRequest, Template, UpdateTemplateRequest};
use anyhow::{Context, Result};
use chrono::Utc;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use tracing::{info, warn};
use uuid::Uuid;

const TEMPLATES_DIR: &str = "./data/templates";

pub struct TemplateEngine {
    templates_dir: PathBuf,
}

impl TemplateEngine {
    pub fn new() -> Result<Self> {
        let dir = Path::new(TEMPLATES_DIR);
        fs::create_dir_all(dir).context("Failed to create templates directory")?;
        Ok(Self {
            templates_dir: dir.to_path_buf(),
        })
    }

    pub fn render(template: &str, variables: &Option<HashMap<String, String>>) -> String {
        let mut result = template.to_string();
        if let Some(vars) = variables {
            for (key, value) in vars {
                let placeholder = format!("{{{{{}}}}}", key);
                result = result.replace(&placeholder, value);
            }
        }
        result
    }

    pub fn list_templates(&self) -> Result<Vec<Template>> {
        let mut templates = Vec::new();
        for entry in fs::read_dir(&self.templates_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) == Some("json") {
                match self.load_template(&path) {
                    Ok(t) => templates.push(t),
                    Err(e) => warn!("Failed to load template {:?}: {}", path, e),
                }
            }
        }
        templates.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        Ok(templates)
    }

    pub fn get_template(&self, id: &str) -> Result<Template, AppError> {
        let path = self.template_path(id);
        if !path.exists() {
            return Err(AppError::TemplateNotFound(id.to_string()));
        }
        self.load_template(&path)
            .map_err(|_| AppError::TemplateNotFound(id.to_string()))
    }

    pub fn create_template(&self, req: CreateTemplateRequest) -> Result<Template> {
        let id = Uuid::new_v4().to_string();
        let now = Utc::now();
        let template = Template {
            id: id.clone(),
            name: req.name,
            subject_template: req.subject_template,
            body_template: req.body_template,
            variables_schema: req.variables_schema,
            created_at: now,
            updated_at: now,
        };
        self.save_template(&template)?;
        info!("Created template: {}", id);
        Ok(template)
    }

    pub fn update_template(&self, id: &str, req: UpdateTemplateRequest) -> Result<Template, AppError> {
        let mut template = self.get_template(id)?;
        let now = Utc::now();

        if let Some(name) = req.name {
            template.name = name;
        }
        if let Some(subject) = req.subject_template {
            template.subject_template = subject;
        }
        if let Some(body) = req.body_template {
            template.body_template = body;
        }
        if req.variables_schema.is_some() {
            template.variables_schema = req.variables_schema;
        }
        template.updated_at = now;

        self.save_template(&template)
            .map_err(|e| AppError::Internal(e.to_string()))?;
        info!("Updated template: {}", id);
        Ok(template)
    }

    pub fn delete_template(&self, id: &str, used_template_ids: &HashSet<String>) -> Result<(), AppError> {
        if used_template_ids.contains(id) {
            return Err(AppError::TemplateInUse(id.to_string()));
        }
        let path = self.template_path(id);
        if !path.exists() {
            return Err(AppError::TemplateNotFound(id.to_string()));
        }
        fs::remove_file(&path).map_err(|e| AppError::Internal(e.to_string()))?;
        info!("Deleted template: {}", id);
        Ok(())
    }

    fn template_path(&self, id: &str) -> PathBuf {
        self.templates_dir.join(format!("{}.json", id))
    }

    fn load_template(&self, path: &Path) -> Result<Template> {
        let content = fs::read_to_string(path).context("Failed to read template file")?;
        let template: Template = serde_json::from_str(&content).context("Failed to parse template")?;
        Ok(template)
    }

    fn save_template(&self, template: &Template) -> Result<()> {
        let path = self.template_path(&template.id);
        let json = serde_json::to_string_pretty(template).context("Failed to serialize template")?;
        fs::write(&path, json).context("Failed to write template file")?;
        Ok(())
    }
}

impl Default for TemplateEngine {
    fn default() -> Self {
        Self::new().expect("Failed to initialize template engine")
    }
}
