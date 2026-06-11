use crate::queue::MailQueue;
use actix_web::{web, HttpResponse, Responder};
use std::sync::Arc;

pub async fn get_stats(queue: web::Data<Arc<MailQueue>>) -> impl Responder {
    let stats = queue.get_stats().await;
    HttpResponse::Ok().json(stats)
}
