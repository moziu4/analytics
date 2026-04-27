use actix_web::{web, HttpResponse, Responder, ResponseError};
use crate::core::operation::analytics::analytics_op::AnalyticsOperation;
use crate::core::domain::analytics::analytics_type::{AnalyticsEvent, MetricQuery, TestEvent, IncomingEvent};
use crate::utils::domains_ids::AgencyID;

pub async fn track_event_handler(
    op: web::Data<AnalyticsOperation>,
    event: web::Json<IncomingEvent>,
) -> impl Responder {
    match op.track_event(event.into_inner()).await {
        Ok(_) => HttpResponse::Ok().finish(),
        Err(e) => e.error_response(),
    }
}

pub async fn track_test_event_handler(
    op: web::Data<AnalyticsOperation>,
    event: web::Json<TestEvent>,
) -> impl Responder {
    match op.track_test_event(event.into_inner()).await {
        Ok(_) => HttpResponse::Ok().finish(),
        Err(e) => e.error_response(),
    }
}

pub async fn get_summary_handler(
    op: web::Data<AnalyticsOperation>,
    query: web::Json<MetricQuery>,
) -> impl Responder {
    match op.get_dashboard_summary(query.into_inner()).await {
        Ok(metrics) => HttpResponse::Ok().json(metrics),
        Err(e) => e.error_response(),
    }
}

pub async fn get_agency_comparison_handler(
    op: web::Data<AnalyticsOperation>,
    agency_id: web::Path<String>,
    query: web::Json<MetricQuery>,
) -> impl Responder {
    let aid = match AgencyID::parse_str(&agency_id) {
        Ok(id) => id,
        Err(_) => return HttpResponse::BadRequest().json("Invalid Agency ID"),
    };

    match op.get_agency_comparison(aid, query.into_inner()).await {
        Ok(metrics) => HttpResponse::Ok().json(metrics),
        Err(e) => e.error_response(),
    }
}

pub async fn get_page_views_handler(
    op: web::Data<AnalyticsOperation>,
    query: web::Json<MetricQuery>,
) -> impl Responder {
    match op.get_page_views(query.into_inner()).await {
        Ok(metrics) => HttpResponse::Ok().json(metrics),
        Err(e) => e.error_response(),
    }
}

pub fn config(cfg: &mut web::ServiceConfig) {
    cfg.service(
        web::scope("/analytics")
            .route("/events", web::post().to(track_event_handler))
            .route("/test-event", web::post().to(track_test_event_handler))
            .route("/summary", web::post().to(get_summary_handler))
            .route("/pages", web::post().to(get_page_views_handler))
            .route("/agency/{agency_id}/compare", web::post().to(get_agency_comparison_handler))
    );
}
