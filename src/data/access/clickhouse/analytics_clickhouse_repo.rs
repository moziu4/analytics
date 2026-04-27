use async_trait::async_trait;
use clickhouse::Client;
use crate::core::domain::analytics::analytics_type::{AnalyticsEvent, MetricQuery, AggregatedMetric, TestEvent};
use crate::core::domain::analytics::analytics_repo::AnalyticsRepo;
use crate::core::domain::analytics::analytics_error::AnalyticsError;
use crate::utils::domains_ids::AgencyID;
use tracing::{info, error};

pub struct ClickhouseAnalyticsRepo {
    client: Client,
    database: String,
}

impl ClickhouseAnalyticsRepo {
    pub fn new(url: &str, user: &str, pass: &str, db: &str) -> Self {
        let client = Client::default()
            .with_url(url)
            .with_user(user)
            .with_password(pass)
            .with_database(db);
        Self { 
            client,
            database: db.to_string(),
        }
    }

    pub async fn init_db(&self) -> Result<(), AnalyticsError> {
        let ddl = r#"
            CREATE TABLE IF NOT EXISTS events (
                event_id String,
                event_type String,
                tenant_id String,
                agency_id String DEFAULT '',
                session_id String DEFAULT '',
                visitor_id String DEFAULT '',
                user_id String DEFAULT '',
                timestamp Int64,
                source String DEFAULT '',
                browser String DEFAULT '',
                page String DEFAULT '',
                page_path String DEFAULT '',
                category String DEFAULT 'general',
                block_id String DEFAULT '',
                block_type String DEFAULT '',
                cta_id String DEFAULT '',
                version String DEFAULT '',
                page_id String DEFAULT '',
                language String DEFAULT '',
                utm_source String DEFAULT '',
                utm_medium String DEFAULT '',
                utm_campaign String DEFAULT '',
                utm_term String DEFAULT '',
                utm_content String DEFAULT ''
            ) ENGINE = MergeTree()
            ORDER BY (tenant_id, timestamp, event_type)
        "#;
        
        info!("Ejecutando DDL de la tabla en la base de datos '{}'...", self.database);
        self.client.query(ddl).execute().await
            .map_err(|e| {
                error!("Fallo crítico en DDL de ClickHouse (Base de datos: {}): {:?}", self.database, e);
                AnalyticsError::DatabaseError(e.to_string())
            })?;

        // 3. Crear tabla de prueba mínima (Fase 0)
        let test_ddl = r#"
            CREATE TABLE IF NOT EXISTS test_events (
                event_id String,
                event_type String,
                tenant_id String,
                category String
            ) ENGINE = MergeTree()
            ORDER BY (tenant_id, event_type)
        "#;
        let _ = self.client.query(test_ddl).execute().await;

        Ok(())
    }
}

#[async_trait]
impl AnalyticsRepo for ClickhouseAnalyticsRepo {
    async fn save_event(&self, event: AnalyticsEvent) -> Result<(), AnalyticsError> {
        let event_id = event.event_id.clone();
        let event_type = event.event_type.clone();
        
        let mut insert = self.client.insert("events").map_err(|err| {
            error!("Error al iniciar inserción: {:?}", err);
            AnalyticsError::DatabaseError(err.to_string())
        })?;
        
        insert.write(&event).await.map_err(|err| {
            error!("Error al escribir datos (discrepancia de bytes?): {:?}", err);
            AnalyticsError::DatabaseError(err.to_string())
        })?;
        
        insert.end().await.map_err(|err| {
            error!("Error al finalizar inserción (WaitForAsyncInsert?): {:?}", err);
            AnalyticsError::DatabaseError(err.to_string())
        })?;
        
        println!("✅ Evento guardado con éxito en ClickHouse: ID={}, Tipo={}", event_id, event_type);
        
        Ok(())
    }

    async fn save_test_event(&self, event: TestEvent) -> Result<(), AnalyticsError> {
        let mut insert = self.client.insert("test_events").map_err(|e| {
            error!("Error al iniciar inserción TEST: {:?}", e);
            AnalyticsError::DatabaseError(e.to_string())
        })?;
        
        insert.write(&event).await.map_err(|e| {
            error!("Error al escribir evento TEST: {:?}", e);
            AnalyticsError::DatabaseError(e.to_string())
        })?;
        
        insert.end().await.map_err(|e| {
            error!("Error al finalizar inserción TEST: {:?}", e);
            AnalyticsError::DatabaseError(e.to_string())
        })?;
        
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
                   WHERE event_type = 'page_view' AND timestamp >= ? AND timestamp <= ?".to_string();
        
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
