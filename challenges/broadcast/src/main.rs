use async_trait::async_trait;
use maelstrom::protocol::{Message, MessageBody};
use maelstrom::{Node, Result, Runtime, done};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_context::context::Context;

#[derive(Default)]
struct BroadcastNode {
    values: Mutex<HashSet<u64>>,
}

#[async_trait]
impl Node for BroadcastNode {
    async fn process(&self, runtime: Runtime, req: Message) -> Result<()> {
        match req.body.typ.as_str() {
            "broadcast" => {
                let mut response = req.body.clone().with_type("broadcast_ok");

                let Some(message) = response
                    .extra
                    .remove("message")
                    .and_then(|value| value.as_u64())
                else {
                    return done(runtime, req);
                };

                let is_new = self.values.lock().unwrap().insert(message);

                if is_new {
                    for node_id in runtime
                        .nodes()
                        .iter()
                        .filter(|id| id.as_str() != runtime.node_id())
                    {
                        loop {
                            let request =
                                serde_json::json!({"type": "broadcast", "message": message});
                            let (ctx, _handle) = Context::with_timeout(Duration::from_millis(500));
                            let acknowledged = matches!(
                                runtime.call(ctx, node_id, request).await,
                                Ok(response) if response.body.typ == "broadcast_ok"
                            );

                            if acknowledged {
                                break;
                            }
                        }
                    }
                }

                runtime.reply(req, response).await
            }

            "read" => {
                let mut response = req.body.clone().with_type("read_ok");
                let messages: Vec<_> = self.values.lock().unwrap().clone().into_iter().collect();

                response
                    .extra
                    .insert("messages".to_string(), messages.into());

                runtime.reply(req, response).await
            }

            "topology" => {
                let response = MessageBody::new().with_type("topology_ok");

                runtime.reply(req, response).await
            }
            _ => done(runtime, req),
        }
    }
}

fn main() -> Result<()> {
    Runtime::init(async {
        Runtime::new()
            .with_handler(Arc::new(BroadcastNode::default()))
            .run()
            .await
    })
}
