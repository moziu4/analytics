use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};
use clickhouse::Row;

#[derive(Serialize, Deserialize, Debug, Clone, Row)]
pub struct AnalyticsEvent {
    #[serde(default = "generate_uuid")]
    pub event_id: String,
    pub event_name: String,
    pub tenant_id: String,
    pub agency_id: Option<String>,
    pub session_id: Option<String>,
    pub visitor_id: Option<String>,
    pub user_id: Option<String>,
    #[serde(default = "current_timestamp")]
    pub timestamp: i64, 
    pub source: String,
    pub page: Option<String>,
    pub category: String,
    pub payload: String, 
    pub metadata: Option<String>,
    pub version: String,
    
    pub block_id: Option<String>,
    pub block_type: Option<String>,
    pub page_id: Option<String>,
}

fn generate_uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn current_timestamp() -> i64 {
    Utc::now().timestamp()
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum EventCategory {
    User,
    Business,
    System,
    Ecommerce,
    Content,
}

impl From<EventCategory> for String {
    fn from(cat: EventCategory) -> Self {
        match cat {
            EventCategory::User => "user".to_string(),
            EventCategory::Business => "business".to_string(),
            EventCategory::System => "system".to_string(),
            EventCategory::Ecommerce => "ecommerce".to_string(),
            EventCategory::Content => "content".to_string(),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MetricQuery {
    pub tenant_id: Option<String>,
    pub agency_id: Option<String>,
    pub start_date: DateTime<Utc>,
    pub end_date: DateTime<Utc>,
    pub event_types: Option<Vec<String>>,
    pub categories: Option<Vec<EventCategory>>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct AggregatedMetric {
    pub label: String,
    pub value: f64,
    pub unit: String,
    pub change_percentage: Option<f64>,
}
