use crate::core::domain::analytics::analytics_repo::AnalyticsRepo;
use crate::core::domain::analytics::analytics_type::{AnalyticsEvent, MetricQuery, AggregatedMetric, TestEvent, IncomingEvent, HubEvent};
use crate::core::domain::analytics::analytics_error::AnalyticsError;
use crate::utils::domains_ids::AgencyID;
use std::sync::Arc;

#[derive(Clone)]
pub struct AnalyticsOperation {
    repo: Arc<dyn AnalyticsRepo + Send + Sync>,
}

impl AnalyticsOperation {
    pub fn new(repo: Arc<dyn AnalyticsRepo + Send + Sync>) -> Self {
        Self { repo }
    }

    pub async fn track_event_internal(&self, event: AnalyticsEvent) -> Result<(), AnalyticsError> {
        self.repo.save_event(event).await
    }

    pub async fn track_event(&self, incoming: IncomingEvent) -> Result<(), AnalyticsError> {
        println!("Evento recibido en el Gateway: {:?}", incoming);

        let timestamp = chrono::DateTime::parse_from_rfc3339(&incoming.timestamp)
            .map(|dt| dt.with_timezone(&chrono::Utc).timestamp())
            .unwrap_or_else(|_| chrono::Utc::now().timestamp());

        let metadata = incoming.metadata.unwrap_or(crate::core::domain::analytics::analytics_type::IncomingMetadata {
            path: None,
            block_id: None,
            block_type: None,
            cta_id: None,
            page_id: None,
        });

        let event = AnalyticsEvent {
            event_id: uuid::Uuid::new_v4().to_string(),
            event_type: incoming.event_type,
            tenant_id: incoming.tenant_id,
            agency_id: "".to_string(), // Podría extraerse de headers si fuera necesario
            session_id: incoming.session_id,
            visitor_id: incoming.visitor_id,
            user_id: incoming.user_id.unwrap_or_default(),
            timestamp,
            source: incoming.source.unwrap_or_else(|| "web".to_string()),
            browser: incoming.browser.unwrap_or_default(),
            page: incoming.page,
            page_path: metadata.path.unwrap_or_default(),
            category: "general".to_string(),
            block_id: metadata.block_id.unwrap_or_default(),
            block_type: metadata.block_type.unwrap_or_default(),
            cta_id: metadata.cta_id.unwrap_or_default(),
            version: "1.0.0".to_string(),
            page_id: incoming.page_id.or(metadata.page_id).unwrap_or_default(),
            language: incoming.language.unwrap_or_default(),
            utm_source: incoming.utm_source.unwrap_or_default(),
            utm_medium: incoming.utm_medium.unwrap_or_default(),
            utm_campaign: incoming.utm_campaign.unwrap_or_default(),
            utm_term: incoming.utm_term.unwrap_or_default(),
            utm_content: incoming.utm_content.unwrap_or_default(),
        };

        println!("Evento transformado para ClickHouse: {:?}", event);

        self.repo.save_event(event).await
    }

    pub async fn track_hub_event(&self, hub_event: HubEvent) -> Result<(), AnalyticsError> {
        println!("Evento recibido desde NATS (Hub): {:?}", hub_event);

        // Transformación de HubEvent a AnalyticsEvent
        // Nota: HubEvent no trae timestamp explícito según el prompt, usamos actual
        let timestamp = chrono::Utc::now().timestamp();

        // Extraer campos de metadata o extra de forma robusta
        let block_id = hub_event.metadata.get("block_id")
            .or_else(|| hub_event.extra.get("block_id"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let block_type = hub_event.metadata.get("block_type")
            .or_else(|| hub_event.extra.get("block_type"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let cta_id = hub_event.metadata.get("cta_id")
            .or_else(|| hub_event.extra.get("cta_id"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let page_id = hub_event.page_id
            .or_else(|| hub_event.metadata.get("page_id").and_then(|v| v.as_str().map(|s| s.to_string())))
            .or_else(|| hub_event.extra.get("page_id").and_then(|v| v.as_str().map(|s| s.to_string())))
            .unwrap_or_default();

        let event = AnalyticsEvent {
            event_id: uuid::Uuid::new_v4().to_string(),
            event_type: hub_event.event_type,
            tenant_id: hub_event.tenant_id,
            agency_id: "".to_string(),
            session_id: hub_event.extra.get("session_id").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            visitor_id: hub_event.extra.get("visitor_id").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            user_id: hub_event.extra.get("user_id").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            timestamp,
            source: hub_event.source,
            browser: hub_event.browser.unwrap_or_default(),
            page: hub_event.metadata.get("path").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            page_path: hub_event.metadata.get("path").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            category: hub_event.extra.get("category").and_then(|v| v.as_str()).unwrap_or("general").to_string(),
            block_id,
            block_type,
            cta_id,
            version: "1.0.0".to_string(),
            page_id,
            language: hub_event.language
                .or_else(|| hub_event.extra.get("language").and_then(|v| v.as_str().map(|s| s.to_string())))
                .unwrap_or_default(),
            utm_source: hub_event.utm_source
                .or_else(|| hub_event.extra.get("utm_source").and_then(|v| v.as_str().map(|s| s.to_string())))
                .unwrap_or_default(),
            utm_medium: hub_event.utm_medium
                .or_else(|| hub_event.extra.get("utm_medium").and_then(|v| v.as_str().map(|s| s.to_string())))
                .unwrap_or_default(),
            utm_campaign: hub_event.utm_campaign
                .or_else(|| hub_event.extra.get("utm_campaign").and_then(|v| v.as_str().map(|s| s.to_string())))
                .unwrap_or_default(),
            utm_term: hub_event.utm_term
                .or_else(|| hub_event.extra.get("utm_term").and_then(|v| v.as_str().map(|s| s.to_string())))
                .unwrap_or_default(),
            utm_content: hub_event.utm_content
                .or_else(|| hub_event.extra.get("utm_content").and_then(|v| v.as_str().map(|s| s.to_string())))
                .unwrap_or_default(),
        };

        println!("Evento de Hub transformado para ClickHouse: {:?}", event);

        self.repo.save_event(event).await
    }

    pub async fn track_test_event(&self, event: TestEvent) -> Result<(), AnalyticsError> {
        self.repo.save_test_event(event).await
    }

    pub async fn get_dashboard_summary(&self, query: MetricQuery) -> Result<Vec<AggregatedMetric>, AnalyticsError> {
        let total_events = self.repo.get_total_events(query.clone()).await?;
        let unique_users = self.repo.get_unique_users(query.clone()).await?;

        Ok(vec![
            AggregatedMetric {
                label: "Total Events".to_string(),
                value: total_events as f64,
                unit: "count".to_string(),
                change_percentage: None,
            },
            AggregatedMetric {
                label: "Unique Users".to_string(),
                value: unique_users as f64,
                unit: "count".to_string(),
                change_percentage: None,
            }
        ])
    }

    pub async fn get_agency_comparison(&self, agency_id: AgencyID, query: MetricQuery) -> Result<Vec<AggregatedMetric>, AnalyticsError> {
        self.repo.compare_tenants(agency_id, query).await
    }

    pub async fn get_page_views(&self, query: MetricQuery) -> Result<Vec<AggregatedMetric>, AnalyticsError> {
        self.repo.get_page_views(query).await
    }
}
