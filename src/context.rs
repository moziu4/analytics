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

        println!("--- Iniciando Contexto de Analíticas ---");
        println!("ClickHouse URL: {}", ch_url);
        println!("ClickHouse User: {}", ch_user);
        println!("ClickHouse DB Target: {}", ch_db);

        // 1. Crear la base de datos usando un cliente que apunta a 'default' (que siempre existe)
        // Intentamos usar la base de datos configurada, pero si falla por no existir, 
        // ClickHouse suele permitir la conexión a 'system' o 'default' para crearla.
        let mut retry_count = 0;
        let max_retries = 10;
        let retry_delay = std::time::Duration::from_secs(5);

        if ch_db != "default" {
            let temp_client = clickhouse::Client::default()
                .with_url(&ch_url)
                .with_user(&ch_user)
                .with_password(&ch_pass);
            
            let create_db_query = format!("CREATE DATABASE IF NOT EXISTS {}", ch_db);
            
            loop {
                match temp_client.query(&create_db_query).execute().await {
                    Ok(_) => {
                        println!("Verificación de Base de Datos '{}' completada.", ch_db);
                        break;
                    },
                    Err(e) => {
                        if retry_count >= max_retries {
                            println!("Aviso: No se pudo verificar/crear la DB '{}' después de {} reintentos: {:?}", ch_db, max_retries, e);
                            break;
                        }
                        println!("Esperando a ClickHouse (Intento {}/{})...", retry_count + 1, max_retries);
                        tokio::time::sleep(retry_delay).await;
                        retry_count += 1;
                    }
                }
            }
        }

        let analytics_repo = Arc::new(ClickhouseAnalyticsRepo::new(&ch_url, &ch_user, &ch_pass, &ch_db));
        
        // Inicializar tabla de ClickHouse
        retry_count = 0;
        loop {
            match analytics_repo.init_db().await {
                Ok(_) => {
                    println!("Tabla de analíticas inicializada correctamente.");
                    break;
                },
                Err(e) => {
                    if retry_count >= max_retries {
                        println!("Error CRÍTICO al inicializar la tabla de ClickHouse: {:?}", e);
                        break;
                    }
                    println!("Esperando para inicializar tablas de ClickHouse (Intento {}/{})...", retry_count + 1, max_retries);
                    tokio::time::sleep(retry_delay).await;
                    retry_count += 1;
                }
            }
        }

        let analytics_op = Arc::new(AnalyticsOperation::new(analytics_repo));

        let nats_service = nats_client.map(|c| Arc::new(NatsService::new(c)));
        
        Self {
                  analytics_op,
                  nats_service,
        }
    }
}
