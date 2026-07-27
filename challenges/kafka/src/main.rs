use async_trait::async_trait;
use maelstrom::kv::{KV, Storage, lin_kv};
use maelstrom::protocol::{Message, MessageBody};
use maelstrom::{Node, Result, Runtime, done};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio_context::context::Context;

struct KafkaNode {
    store: Storage,
}

impl KafkaNode {
    fn new(store: Storage) -> Self {
        Self { store }
    }
}

#[async_trait]
impl Node for KafkaNode {
    async fn process(&self, runtime: Runtime, req: Message) -> Result<()> {
        match req.body.typ.as_str() {
            "send" => {
                let (Some(key), Some(msg)) = (
                    req.body.extra.get("key").and_then(|v| v.as_str()),
                    req.body.extra.get("msg").and_then(|v| v.as_u64()),
                ) else {
                    return done(runtime, req);
                };

                let offset = {
                    let storage_key = log_key(key);

                    loop {
                        let (get_ctx, _handle) = Context::new();
                        let old: Vec<u64> = self
                            .store
                            .get(get_ctx, storage_key.clone())
                            .await
                            .unwrap_or_default();

                        let offset = old.len();
                        let (cas_ctx, _handle) = Context::new();

                        let new: Vec<_> = old.iter().copied().chain([msg]).collect();
                        let result = self
                            .store
                            .cas(cas_ctx, storage_key.clone(), old, new, true)
                            .await;

                        if result.is_ok() {
                            break offset;
                        }
                    }
                };

                let mut response = MessageBody::new();
                response.extra.insert("offset".to_string(), offset.into());

                runtime.reply(req, response).await
            }
            "poll" => {
                let Some(offsets): Option<HashMap<String, usize>> =
                    req.body.extra.get("offsets").and_then(parse)
                else {
                    return done(runtime, req);
                };

                let mut msgs = HashMap::new();

                for (key, offset) in offsets {
                    let (get_ctx, _handle) = Context::new();
                    let log: Vec<u64> = self
                        .store
                        .get(get_ctx, log_key(&key))
                        .await
                        .unwrap_or_default();

                    let start = offset.min(log.len());
                    let pairs: Vec<_> = log
                        .iter()
                        .skip(start)
                        .copied()
                        .enumerate()
                        .map(|(index, message)| (start + index, message))
                        .collect();

                    msgs.insert(key, pairs);
                }

                let msgs = serde_json::to_value(msgs)?;

                let mut response = MessageBody::new();
                response.extra.insert("msgs".to_string(), msgs);

                runtime.reply(req, response).await
            }
            "commit_offsets" => {
                let Some(offsets): Option<HashMap<String, usize>> =
                    req.body.extra.get("offsets").and_then(parse)
                else {
                    return done(runtime, req);
                };

                for (key, offset) in offsets {
                    let (put_ctx, _handle) = Context::new();

                    self.store
                        .put(put_ctx, committed_offset_key(&key), offset)
                        .await?;
                }

                runtime.reply(req, MessageBody::new()).await
            }
            "list_committed_offsets" => {
                let Some(keys): Option<Vec<String>> = req.body.extra.get("keys").and_then(parse)
                else {
                    return done(runtime, req);
                };

                let mut offsets: HashMap<String, usize> = HashMap::new();

                for key in keys {
                    let (get_ctx, _handle) = Context::new();

                    if let Ok(offset) = self.store.get(get_ctx, committed_offset_key(&key)).await {
                        offsets.insert(key, offset);
                    }
                }

                let offsets = serde_json::to_value(offsets)?;

                let mut response = MessageBody::new();
                response.extra.insert("offsets".to_string(), offsets);

                runtime.reply(req, response).await
            }
            _ => done(runtime, req),
        }
    }
}

fn log_key(key: &str) -> String {
    format!("log/{key}")
}

fn committed_offset_key(key: &str) -> String {
    format!("committed_offset/{key}")
}

fn parse<T: DeserializeOwned>(value: &Value) -> Option<T> {
    serde_json::from_value(value.clone()).ok()
}

fn main() -> Result<()> {
    Runtime::init(async {
        let runtime = Runtime::new();
        let store = lin_kv(runtime.clone());
        let node = Arc::new(KafkaNode::new(store));

        runtime.with_handler(node).run().await
    })
}
