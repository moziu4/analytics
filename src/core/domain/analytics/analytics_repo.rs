use async_trait::async_trait;
use crate::core::domain::analytics::analytics_type::{AnalyticsEvent, MetricQuery, AggregatedMetric, TestEvent};
use crate::core::domain::analytics::analytics_error::AnalyticsError;
use crate::utils::domains_ids::AgencyID;

#[async_trait]
pub trait AnalyticsRepo {
    async fn save_event(&self, event: AnalyticsEvent) -> Result<(), AnalyticsError>;
    async fn save_test_event(&self, event: TestEvent) -> Result<(), AnalyticsError>;
    async fn get_events_by_query(&self, query: MetricQuery) -> Result<Vec<AnalyticsEvent>, AnalyticsError>;
    
    // Métricas específicas para dashboards
    async fn get_total_events(&self, query: MetricQuery) -> Result<u64, AnalyticsError>;
    async fn get_unique_users(&self, query: MetricQuery) -> Result<u64, AnalyticsError>;
    
    async fn compare_tenants(&self, agency_id: AgencyID, query: MetricQuery) -> Result<Vec<AggregatedMetric>, AnalyticsError>;

    // Páginas visitadas
    async fn get_page_views(&self, query: MetricQuery) -> Result<Vec<AggregatedMetric>, AnalyticsError>;
}
