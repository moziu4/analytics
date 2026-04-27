use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};
use clickhouse::Row;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct IncomingMetadata {
    pub path: Option<String>,
    pub block_id: Option<String>,
    pub block_type: Option<String>,
    pub cta_id: Option<String>,
    pub page_id: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct IncomingEvent {
    pub event_type: String,
    #[serde(deserialize_with = "deserialize_tenant_id")]
    pub tenant_id: String,
    pub session_id: String,
    pub visitor_id: String,
    pub user_id: Option<String>,
    pub timestamp: String, // ISO 8601 del SDK
    pub page: String,
    pub source: Option<String>,
    pub browser: Option<String>,
    pub page_id: Option<String>,
    pub language: Option<String>,
    pub utm_source: Option<String>,
    pub utm_medium: Option<String>,
    pub utm_campaign: Option<String>,
    pub utm_term: Option<String>,
    pub utm_content: Option<String>,
    pub metadata: Option<IncomingMetadata>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct HubEvent {
    pub tenant_id: String,
    pub event_type: String,
    #[serde(default = "default_hub_source")]
    pub source: String,
    pub browser: Option<String>,
    pub page_id: Option<String>,
    pub language: Option<String>,
    pub utm_source: Option<String>,
    pub utm_medium: Option<String>,
    pub utm_campaign: Option<String>,
    pub utm_term: Option<String>,
    pub utm_content: Option<String>,
    pub metadata: serde_json::Value,
    #[serde(flatten)]
    pub extra: std::collections::HashMap<String, serde_json::Value>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Row)]
pub struct AnalyticsEvent {
    #[serde(default = "generate_uuid")]
    pub event_id: String,
    pub event_type: String,
    pub tenant_id: String,
    pub agency_id: String,
    pub session_id: String,
    pub visitor_id: String,
    pub user_id: String,
    pub timestamp: i64, 
    pub source: String,
    pub browser: String,
    pub page: String,
    pub page_path: String,
    pub category: String,
    pub block_id: String,
    pub block_type: String,
    pub cta_id: String,
    pub version: String,
    pub page_id: String,
    pub language: String,
    pub utm_source: String,
    pub utm_medium: String,
    pub utm_campaign: String,
    pub utm_term: String,
    pub utm_content: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, Row)]
pub struct TestEvent {
    pub event_id: String,
    pub event_type: String,
    #[serde(deserialize_with = "deserialize_tenant_id")]
    pub tenant_id: String,
    pub category: String,
}

fn default_source() -> String {
    "web".to_string()
}

fn default_version() -> String {
    "1.0.0".to_string()
}

fn deserialize_tenant_id<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum RawTenantId {
        String(String),
        MongoId {
            #[serde(rename = "$oid")]
            oid: String,
        },
    }

    match RawTenantId::deserialize(deserializer)? {
        RawTenantId::String(s) => Ok(s),
        RawTenantId::MongoId { oid } => Ok(oid),
    }
}

fn deserialize_optional_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = Option::<String>::deserialize(deserializer)?;
    match s {
        Some(val) if val.is_empty() => Ok(None),
        _ => Ok(s),
    }
}

fn generate_uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn current_timestamp() -> i64 {
    Utc::now().timestamp()
}

fn default_hub_source() -> String {
    "hub".to_string()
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
