use async_trait::async_trait;
use maelstrom::kv::{KV, Storage, seq_kv};
use maelstrom::protocol::Message;
use maelstrom::{Node, Result, Runtime, done};
use std::sync::Arc;
use tokio_context::context::Context;

const COUNTER_KEY: &str = "counter";

struct CounterNode {
    store: Storage,
}

impl CounterNode {
    pub fn new(store: Storage) -> Self {
        Self { store }
    }
}

#[async_trait]
impl Node for CounterNode {
    async fn process(&self, runtime: Runtime, req: Message) -> Result<()> {
        match req.body.typ.as_str() {
            "add" => {
                let mut response = req.body.clone().with_type("add_ok");

                let Some(delta) = response
                    .extra
                    .remove("delta")
                    .and_then(|value| value.as_u64())
                else {
                    return done(runtime, req);
                };

                let store = self.store.clone();

                runtime.spawn(async move {
                    loop {
                        let (get_ctx, _get_handle) = Context::new();
                        let old = store
                            .get(get_ctx, COUNTER_KEY.to_string())
                            .await
                            .unwrap_or(0);

                        let (cas_ctx, _cas_handle) = Context::new();
                        let result = store
                            .cas(cas_ctx, COUNTER_KEY.to_string(), old, old + delta, true)
                            .await;

                        if result.is_ok() {
                            break;
                        }
                    }
                });

                runtime.reply(req, response).await
            }

            "read" => {
                let (ctx, _handle) = Context::new();

                let value = self
                    .store
                    .get(ctx, COUNTER_KEY.to_string())
                    .await
                    .unwrap_or(0);

                let mut response = req.body.clone().with_type("read_ok");
                response.extra.insert("value".to_string(), value.into());

                runtime.reply(req, response).await
            }
            _ => done(runtime, req),
        }
    }
}

fn main() -> Result<()> {
    Runtime::init(async {
        let runtime = Runtime::new();
        let store = seq_kv(runtime.clone());
        let node = Arc::new(CounterNode::new(store));

        runtime.with_handler(node).run().await
    })
}
