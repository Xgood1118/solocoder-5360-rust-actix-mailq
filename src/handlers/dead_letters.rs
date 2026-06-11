use crate::models::{PaginatedResponse, AppError};
use crate::queue::MailQueue;
use actix_web::{web, HttpResponse, Responder};
use std::sync::Arc;
use uuid::Uuid;

pub async fn list_dead_letters(
    queue: web::Data<Arc<MailQueue>>,
    query: web::Query<PaginationQuery>,
) -> Result<impl Responder, AppError> {
    let page = query.page.unwrap_or(1).max(1);
    let page_size = query.page_size.unwrap_or(20).clamp(1, 100);

    let (items, total) = queue.list_dead_letters(page, page_size).await;

    Ok(HttpResponse::Ok().json(PaginatedResponse {
        items,
        page,
        page_size,
        total,
    }))
}

pub async fn retry_dead_letter(
    queue: web::Data<Arc<MailQueue>>,
    id: web::Path<Uuid>,
) -> Result<impl Responder, AppError> {
    let mail_id = id.into_inner();
    queue.retry_dead_letter(mail_id).await?;
    Ok(HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "mail_id": mail_id,
        "message": "Dead letter retried successfully"
    })))
}

#[derive(Debug, serde::Deserialize)]
pub struct PaginationQuery {
    pub page: Option<u32>,
    pub page_size: Option<u32>,
}
