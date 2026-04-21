use std::env;
use std::sync::Arc;

use crate::data::access::{
    clickhouse::analytics_clickhouse_repo::ClickhouseAnalyticsRepo,
};
use crate::core::operation::analytics::analytics_op::AnalyticsOperation;
use crate::handlers::message::nats_service::NatsService;

#[derive(Clone)]
pub struct Context
{
    pub analytics_op: Arc<AnalyticsOperation>,
    pub nats_service: Option<Arc<NatsService>>,
}


impl Context
{
    pub async fn new(nats_client: Option<async_nats::Client>) -> Self
    {
        // Configuración de ClickHouse
        let ch_url = env::var("CLICKHOUSE_URL").unwrap_or_else(|_| "http://localhost:8123".to_string());
        let ch_user = env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_string());
        let ch_pass = env::var("CLICKHOUSE_PASSWORD").unwrap_or_else(|_| "".to_string());
        let ch_db = env::var("CLICKHOUSE_DATABASE").unwrap_or_else(|_| "default".to_string());

        let analytics_repo = Arc::new(ClickhouseAnalyticsRepo::new(&ch_url, &ch_user, &ch_pass, &ch_db));
        
        // Inicializar tabla de ClickHouse
        if let Err(e) = analytics_repo.init_db().await {
            eprintln!("Error al inicializar la base de datos de ClickHouse: {:?}", e);
        }

        let analytics_op = Arc::new(AnalyticsOperation::new(analytics_repo));

        let nats_service = nats_client.map(|c| Arc::new(NatsService::new(c)));
        
        Self {
                  analytics_op,
                  nats_service,
        }
    }
}
