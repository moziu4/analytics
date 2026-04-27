use std::{env, io, sync::Arc};
use actix_cors::Cors;
use actix_web::{
    dev::RequestHead,
    http::header::{self, HeaderValue},
    web,
    App,
    HttpServer,
};

use analytic::context::Context;
use env_logger::Env;

use analytic::handlers::message::nats_service::connect_nats;
use analytic::handlers::message::analytics::{
    user_consumer, catalog_consumer, cart_consumer, order_consumer, payment_consumer, other_consumers, hub_consumer
};

#[actix_web::main]
async fn main() -> io::Result<()>
{
    env_logger::init_from_env(Env::default().default_filter_or("debug"));
    let nats_client = connect_nats().await;
    let context = Arc::new(Context::new(nats_client.clone()).await);
    
    // Iniciar consumidores NATS si el cliente está disponible
    if let Some(nc) = nats_client {
        let js = async_nats::jetstream::new(nc.clone());
        
        // Asegurar que el stream existe
        let _ = js.get_or_create_stream(async_nats::jetstream::stream::Config {
            name: "ANALYTICS".to_string(),
            subjects: vec!["analytics.>".to_string()],
            ..Default::default()
        }).await;

        let op = context.analytics_op.clone();

        // Lanzar consumidores en segundo plano
        tokio::spawn(user_consumer::start_user_consumer(js.clone(), op.clone()));
        tokio::spawn(catalog_consumer::start_catalog_consumer(js.clone(), op.clone()));
        tokio::spawn(cart_consumer::start_cart_consumer(js.clone(), op.clone()));
        tokio::spawn(order_consumer::start_order_consumer(js.clone(), op.clone()));
        tokio::spawn(payment_consumer::start_payment_consumer(js.clone(), op.clone()));
        tokio::spawn(other_consumers::start_content_consumer(js.clone(), op.clone()));
        tokio::spawn(other_consumers::start_tenant_consumer(js.clone(), op.clone()));
        tokio::spawn(hub_consumer::start_hub_consumer(nc, op.clone()));
    }



    HttpServer::new(move || {
        App::new().wrap(Cors::default().allowed_origin_fn(|origin: &HeaderValue, _req_head: &RequestHead| {
            if let Ok(origin_str) = origin.to_str()
            {
                origin_str == env::var("URL_FRONT_DEV").unwrap()
                    || origin_str == env::var("URL_FRONT").unwrap()
            }
            else
            {
                false
            }
        })
            .allowed_methods(vec!["GET", "POST", "OPTIONS"])
            .allowed_headers(vec![header::CONTENT_TYPE, header::AUTHORIZATION])
            .max_age(3600))
            .app_data(web::Data::new(context.clone()))
            .app_data(web::Data::from(context.analytics_op.clone()))
            .configure(analytic::handlers::http::analytics::analytics_routes::config)
    }).bind(env::var("HTTP_BIND").unwrap().to_string())?
        .run()
        .await
}
