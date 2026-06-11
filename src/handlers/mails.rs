use crate::models::{
    CreateMailRequest, CreateMailResponse, MailStatus, PaginatedResponse, AppError,
};
use crate::queue::MailQueue;
use crate::templates::TemplateEngine;
use actix_web::{web, HttpResponse, Responder};
use std::sync::Arc;
use uuid::Uuid;

pub async fn create_mail(
    queue: web::Data<Arc<MailQueue>>,
    template_engine: web::Data<Arc<TemplateEngine>>,
    req: web::Json<CreateMailRequest>,
) -> Result<impl Responder, AppError> {
    let mail = queue.enqueue(req.into_inner(), template_engine.get_ref()).await?;

    Ok(HttpResponse::Ok().json(CreateMailResponse {
        mail_id: mail.mail_id,
        status: mail.status,
        queued_at: mail.created_at,
    }))
}

pub async fn get_mail(
    queue: web::Data<Arc<MailQueue>>,
    id: web::Path<Uuid>,
) -> Result<impl Responder, AppError> {
    let mail_id = id.into_inner();
    let mail = queue
        .get_mail(mail_id)
        .await
        .ok_or(AppError::MailNotFound(mail_id))?;
    Ok(HttpResponse::Ok().json(mail))
}

pub async fn list_mails(
    queue: web::Data<Arc<MailQueue>>,
    query: web::Query<ListMailsQuery>,
) -> Result<impl Responder, AppError> {
    let page = query.page.unwrap_or(1).max(1);
    let page_size = query.page_size.unwrap_or(20).clamp(1, 100);
    let status = query.status.clone();

    let (items, total) = queue.list_mails(status, page, page_size).await;

    Ok(HttpResponse::Ok().json(PaginatedResponse {
        items,
        page,
        page_size,
        total,
    }))
}

#[derive(Debug, serde::Deserialize)]
pub struct ListMailsQuery {
    pub status: Option<MailStatus>,
    pub page: Option<u32>,
    pub page_size: Option<u32>,
}
