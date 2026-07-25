use async_trait::async_trait;
use maelstrom::protocol::{Message, MessageBody};
use maelstrom::{Node, Result, Runtime, done};
use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::time::{Instant, timeout_at};
use tokio_context::context::Context;

const BATCH_DELAY: Duration = Duration::from_millis(50);
const CHILDREN_COUNT: usize = 3;

#[derive(Default)]
struct BroadcastNode {
    values: Mutex<HashSet<u64>>,
    propagated: Mutex<HashSet<u64>>,
    buffer: OnceLock<UnboundedSender<u64>>,
}

impl BroadcastNode {
    fn propagate(&self, message: u64) {
        if self.propagated.lock().unwrap().insert(message)
            && let Some(buffer) = self.buffer.get()
        {
            buffer.send(message).expect("failed to buffer message");
        }
    }

    fn start_gossip(&self, runtime: &Runtime, root: String, message: u64) {
        let task_runtime = runtime.clone();

        runtime.spawn(async move {
            loop {
                let request = serde_json::json!({"type": "gossip", "messages": [message]});
                let (ctx, _handle) = Context::with_timeout(Duration::from_millis(500));

                let acknowledged = matches!(
                    task_runtime.call(ctx, root.clone(), request).await,
                    Ok(response) if response.body.typ == "gossip_ok"
                );

                if acknowledged {
                    break;
                }
            }
        });
    }

    fn spawn_worker(
        &self,
        runtime: &Runtime,
        children: Vec<String>,
        mut buffer: UnboundedReceiver<u64>,
    ) {
        let worker_runtime = runtime.clone();

        runtime.spawn(async move {
            while let Some(message) = buffer.recv().await {
                let deadline = Instant::now() + BATCH_DELAY;
                let mut batch = vec![message];

                while let Ok(Some(message)) = timeout_at(deadline, buffer.recv()).await {
                    batch.push(message);
                }

                for child in &children {
                    let task_runtime = worker_runtime.clone();
                    let target = child.clone();
                    let batch = batch.clone();

                    worker_runtime.spawn(async move {
                        loop {
                            let (ctx, _handle) = Context::with_timeout(Duration::from_millis(500));
                            let request = serde_json::json!({"type": "gossip", "messages": &batch});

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
                        self.propagate(message);
                    } else {
                        self.start_gossip(&runtime, root.clone(), message);
                    }
                }

                runtime.reply(req, response).await
            }

            "gossip" => {
                let mut response = req.body.clone().with_type("gossip_ok");

                let Some(messages) = response
                    .extra
                    .remove("messages")
                    .and_then(|value| serde_json::from_value::<Vec<u64>>(value).ok())
                else {
                    return done(runtime, req);
                };

                for message in messages {
                    self.values.lock().unwrap().insert(message);
                    self.propagate(message);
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
                let children: Vec<String> = runtime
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

                let (sender, receiver) = mpsc::unbounded_channel();

                self.spawn_worker(&runtime, children, receiver);
                self.buffer.set(sender).expect("failed to set buffer");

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
