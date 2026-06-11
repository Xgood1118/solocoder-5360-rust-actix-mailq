use crate::models::{CreateTemplateRequest, UpdateTemplateRequest, AppError};
use crate::queue::MailQueue;
use crate::templates::TemplateEngine;
use actix_web::{web, HttpResponse, Responder};
use std::sync::Arc;

pub async fn list_templates(
    template_engine: web::Data<Arc<TemplateEngine>>,
) -> Result<impl Responder, AppError> {
    let templates = template_engine
        .list_templates()
        .map_err(|e| AppError::Internal(e.to_string()))?;
    Ok(HttpResponse::Ok().json(templates))
}

pub async fn create_template(
    template_engine: web::Data<Arc<TemplateEngine>>,
    req: web::Json<CreateTemplateRequest>,
) -> Result<impl Responder, AppError> {
    let template = template_engine
        .create_template(req.into_inner())
        .map_err(|e| AppError::Internal(e.to_string()))?;
    Ok(HttpResponse::Ok().json(template))
}

pub async fn update_template(
    template_engine: web::Data<Arc<TemplateEngine>>,
    id: web::Path<String>,
    req: web::Json<UpdateTemplateRequest>,
) -> Result<impl Responder, AppError> {
    let template = template_engine.update_template(&id.into_inner(), req.into_inner())?;
    Ok(HttpResponse::Ok().json(template))
}

pub async fn delete_template(
    template_engine: web::Data<Arc<TemplateEngine>>,
    queue: web::Data<Arc<MailQueue>>,
    id: web::Path<String>,
) -> Result<impl Responder, AppError> {
    let template_id = id.into_inner();
    let used_ids = queue.get_used_template_ids().await;
    template_engine.delete_template(&template_id, &used_ids)?;
    Ok(HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "message": "Template deleted successfully"
    })))
}
