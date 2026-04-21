use async_trait::async_trait;
use clickhouse::Client;
use crate::core::domain::analytics::analytics_type::{AnalyticsEvent, MetricQuery, AggregatedMetric};
use crate::core::domain::analytics::analytics_repo::AnalyticsRepo;
use crate::core::domain::analytics::analytics_error::AnalyticsError;
use crate::utils::domains_ids::AgencyID;

pub struct ClickhouseAnalyticsRepo {
    client: Client,
}

impl ClickhouseAnalyticsRepo {
    pub fn new(url: &str, user: &str, pass: &str, db: &str) -> Self {
        let client = Client::default()
            .with_url(url)
            .with_user(user)
            .with_password(pass)
            .with_database(db);
        Self { client }
    }

    pub async fn init_db(&self) -> Result<(), AnalyticsError> {
        let ddl = r#"
            CREATE TABLE IF NOT EXISTS events (
                event_id String,
                event_name String,
                tenant_id String,
                agency_id Nullable(String),
                session_id Nullable(String),
                visitor_id Nullable(String),
                user_id Nullable(String),
                timestamp Int64,
                source String,
                page Nullable(String),
                category String,
                payload String,
                metadata Nullable(String),
                version String,
                block_id Nullable(String),
                block_type Nullable(String),
                page_id Nullable(String)
            ) ENGINE = MergeTree()
            ORDER BY (tenant_id, timestamp, event_name)
        "#;
        self.client.query(ddl).execute().await
            .map_err(|e| AnalyticsError::DatabaseError(e.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl AnalyticsRepo for ClickhouseAnalyticsRepo {
    async fn save_event(&self, event: AnalyticsEvent) -> Result<(), AnalyticsError> {
        let mut insert = self.client.insert("events").map_err(|e| AnalyticsError::DatabaseError(e.to_string()))?;
        insert.write(&event).await.map_err(|e| AnalyticsError::DatabaseError(e.to_string()))?;
        insert.end().await.map_err(|e| AnalyticsError::DatabaseError(e.to_string()))?;
        Ok(())
    }

    async fn get_events_by_query(&self, query: MetricQuery) -> Result<Vec<AnalyticsEvent>, AnalyticsError> {
        let mut sql = "SELECT * FROM events WHERE timestamp >= ? AND timestamp <= ?".to_string();
        
        if query.tenant_id.is_some() {
            sql.push_str(" AND tenant_id = ?");
        }

        let cursor = self.client.query(&sql)
            .bind(query.start_date.timestamp())
            .bind(query.end_date.timestamp());

        let cursor = if let Some(tid) = &query.tenant_id {
            cursor.bind(tid.clone())
        } else {
            cursor
        };

        let events = cursor.fetch_all::<AnalyticsEvent>().await
            .map_err(|e| AnalyticsError::DatabaseError(e.to_string()))?;
        
        Ok(events)
    }

    async fn get_total_events(&self, query: MetricQuery) -> Result<u64, AnalyticsError> {
        let mut sql = "SELECT count() FROM events WHERE timestamp >= ? AND timestamp <= ?".to_string();
        if query.tenant_id.is_some() {
            sql.push_str(" AND tenant_id = ?");
        }

        let cursor = self.client.query(&sql)
            .bind(query.start_date.timestamp())
            .bind(query.end_date.timestamp());

        let cursor = if let Some(tid) = &query.tenant_id {
            cursor.bind(tid.clone())
        } else {
            cursor
        };

        let count: u64 = cursor.fetch_one().await
            .map_err(|e| AnalyticsError::DatabaseError(e.to_string()))?;
        
        Ok(count)
    }

    async fn get_unique_users(&self, query: MetricQuery) -> Result<u64, AnalyticsError> {
        let mut sql = "SELECT uniq(user_id) FROM events WHERE timestamp >= ? AND timestamp <= ? AND user_id IS NOT NULL".to_string();
        if query.tenant_id.is_some() {
            sql.push_str(" AND tenant_id = ?");
        }

        let cursor = self.client.query(&sql)
            .bind(query.start_date.timestamp())
            .bind(query.end_date.timestamp());

        let cursor = if let Some(tid) = &query.tenant_id {
            cursor.bind(tid.clone())
        } else {
            cursor
        };

        let count: u64 = cursor.fetch_one().await
            .map_err(|e| AnalyticsError::DatabaseError(e.to_string()))?;
        
        Ok(count)
    }

    async fn compare_tenants(&self, agency_id: AgencyID, query: MetricQuery) -> Result<Vec<AggregatedMetric>, AnalyticsError> {
        let sql = "SELECT tenant_id as label, count() as value FROM events 
                   WHERE agency_id = ? AND timestamp >= ? AND timestamp <= ? 
                   GROUP BY tenant_id";
        
        let cursor = self.client.query(sql)
            .bind(agency_id.to_string())
            .bind(query.start_date.timestamp())
            .bind(query.end_date.timestamp());

        // Necesitamos una estructura intermedia para deserializar el resultado de ClickHouse
        #[derive(clickhouse::Row, serde::Deserialize)]
        struct RowResult {
            label: String,
            #[serde(rename = "value")]
            count_value: u64,
        }

        let rows = cursor.fetch_all::<RowResult>().await
            .map_err(|e| AnalyticsError::DatabaseError(e.to_string()))?;
        
        Ok(rows.into_iter().map(|r| AggregatedMetric {
            label: r.label,
            value: r.count_value as f64,
            unit: "events".to_string(),
            change_percentage: None,
        }).collect())
    }

    async fn get_page_views(&self, query: MetricQuery) -> Result<Vec<AggregatedMetric>, AnalyticsError> {
        let mut sql = "SELECT page as label, count() as value FROM events 
                   WHERE event_name = 'page_view' AND timestamp >= ? AND timestamp <= ?".to_string();
        
        if query.tenant_id.is_some() {
            sql.push_str(" AND tenant_id = ?");
        }
        
        sql.push_str(" GROUP BY page ORDER BY value DESC");

        let cursor = self.client.query(&sql)
            .bind(query.start_date.timestamp())
            .bind(query.end_date.timestamp());

        let cursor = if let Some(tid) = &query.tenant_id {
            cursor.bind(tid.clone())
        } else {
            cursor
        };

        #[derive(clickhouse::Row, serde::Deserialize)]
        struct RowResult {
            label: String,
            value: u64,
        }

        let rows = cursor.fetch_all::<RowResult>().await
            .map_err(|e| AnalyticsError::DatabaseError(e.to_string()))?;
        
        Ok(rows.into_iter().map(|r| AggregatedMetric {
            label: r.label,
            value: r.value as f64,
            unit: "views".to_string(),
            change_percentage: None,
        }).collect())
    }
}
