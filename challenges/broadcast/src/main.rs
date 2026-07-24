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
    propagated: Mutex<HashSet<u64>>,
    children: Mutex<Vec<String>>,
}

impl BroadcastNode {
    fn propagate(&self, runtime: &Runtime, message: u64) {
        if self.propagated.lock().unwrap().insert(message) {
            let children = self.children.lock().unwrap().clone();

            for child in children {
                Self::spawn_gossip(runtime, child, message);
            }
        }
    }

    fn spawn_gossip(runtime: &Runtime, target: String, message: u64) {
        let task_runtime = runtime.clone();

        runtime.spawn(async move {
            loop {
                let request = serde_json::json!({"type": "gossip", "message": message});
                let (ctx, _handle) = Context::with_timeout(Duration::from_millis(500));

                let acknowledged = matches!(
                    task_runtime.call(ctx, target.clone(), request).await,
                    Ok(response) if response.body.typ == "gossip_ok"
                );

                if acknowledged {
                    break;
                }
            }
        });
    }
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

                if is_new && let Some(root) = runtime.nodes().first() {
                    if root == runtime.node_id() {
                        self.propagate(&runtime, message);
                    } else {
                        Self::spawn_gossip(&runtime, root.clone(), message);
                    }
                }

                runtime.reply(req, response).await
            }

            "gossip" => {
                let mut response = req.body.clone().with_type("gossip_ok");

                let Some(message) = response
                    .extra
                    .remove("message")
                    .and_then(|value| value.as_u64())
                else {
                    return done(runtime, req);
                };

                self.values.lock().unwrap().insert(message);
                self.propagate(&runtime, message);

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
                const CHILDREN_COUNT: usize = 3;

                let children = runtime
                    .nodes()
                    .iter()
                    .position(|node_id| node_id == runtime.node_id())
                    .map(|index| {
                        (1..=CHILDREN_COUNT)
                            .map(|offset| CHILDREN_COUNT * index + offset)
                            .filter_map(|child_index| runtime.nodes().get(child_index).cloned())
                            .collect()
                    })
                    .unwrap_or_default();

                *self.children.lock().unwrap() = children;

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
