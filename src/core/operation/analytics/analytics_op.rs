use crate::core::domain::analytics::analytics_repo::AnalyticsRepo;
use crate::core::domain::analytics::analytics_type::{AnalyticsEvent, MetricQuery, AggregatedMetric};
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

    pub async fn track_event(&self, event: AnalyticsEvent) -> Result<(), AnalyticsError> {
        // Aquí se podrían añadir validaciones extra o enriquecimiento de datos
        self.repo.save_event(event).await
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
