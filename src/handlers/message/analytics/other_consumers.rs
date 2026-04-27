use async_nats::jetstream::Context;
use futures_util::StreamExt;
use std::sync::Arc;
use crate::core::operation::analytics::analytics_op::AnalyticsOperation;
use crate::core::domain::analytics::analytics_type::AnalyticsEvent;
use tracing::{info, error};

async fn run_consumer(
    js: Context,
    op: Arc<AnalyticsOperation>,
    stream_name: &str,
    subject: &str,
    durable_name: &str,
) {
    let consumer = js.create_consumer_on_stream(async_nats::jetstream::consumer::pull::Config {
        durable_name: Some(durable_name.to_string()),
        filter_subject: subject.to_string(),
        ..Default::default()
    }, stream_name.to_string()).await.expect(&format!("Failed to create NATS consumer for {}", subject));

    let mut messages = consumer.messages().await.expect("Failed to get messages");

    info!("NATS Analytics Consumer started on subject: {}", subject);

    while let Some(Ok(msg)) = messages.next().await {
        let event: Result<AnalyticsEvent, _> = serde_json::from_slice(&msg.payload);
        
        match event {
            Ok(e) => {
                if let Err(err) = op.track_event_internal(e).await {
                    error!("Error saving event from NATS ({}): {:?}", subject, err);
                } else {
                    let _ = msg.ack().await;
                }
            },
            Err(err) => {
                error!("Error deserializing NATS message on {}: {:?}", subject, err);
                let _ = msg.ack().await;
            }
        }
    }
}

pub async fn start_content_consumer(js: Context, op: Arc<AnalyticsOperation>) {
    run_consumer(js, op, "ANALYTICS", "analytics.content.>", "analytics_content_processor").await;
}

pub async fn start_tenant_consumer(js: Context, op: Arc<AnalyticsOperation>) {
    run_consumer(js, op, "ANALYTICS", "analytics.tenant.>", "analytics_tenant_processor").await;
}
