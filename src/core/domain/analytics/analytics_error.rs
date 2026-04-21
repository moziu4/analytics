use thiserror::Error;

#[derive(Error, Debug)]
pub enum AnalyticsError {
    #[error("Database error: {0}")]
    DatabaseError(String),
    
    #[error("Event validation error: {0}")]
    ValidationError(String),
    
    #[error("NATS error: {0}")]
    NatsError(String),
    
    #[error("Unauthorized access to tenant data")]
    Unauthorized,

    #[error("Not found: {0}")]
    NotFound(String),
}

impl actix_web::ResponseError for AnalyticsError {
    fn error_response(&self) -> actix_web::HttpResponse {
        match self {
            AnalyticsError::DatabaseError(_) => actix_web::HttpResponse::InternalServerError().json("Internal Database Error"),
            AnalyticsError::ValidationError(msg) => actix_web::HttpResponse::BadRequest().json(msg),
            AnalyticsError::NatsError(_) => actix_web::HttpResponse::InternalServerError().json("Messaging System Error"),
            AnalyticsError::Unauthorized => actix_web::HttpResponse::Unauthorized().json("Unauthorized"),
            AnalyticsError::NotFound(msg) => actix_web::HttpResponse::NotFound().json(msg),
        }
    }
}
