use async_trait::async_trait;
use maelstrom::protocol::{Message, MessageBody};
use maelstrom::{Node, Result, Runtime, done};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct KafkaNode {
    logs: Mutex<HashMap<String, Vec<u64>>>,
    committed_offsets: Mutex<HashMap<String, usize>>,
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
                    let mut logs = self.logs.lock().unwrap();
                    let log = logs.entry(key.to_owned()).or_default();

                    let offset = log.len();
                    log.push(msg);

                    offset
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

                let msgs: HashMap<_, _> = {
                    let mut logs = self.logs.lock().unwrap();

                    offsets
                        .iter()
                        .map(|(key, offset)| {
                            let log = logs.entry(key.clone()).or_default();
                            let start = (*offset).min(log.len());

                            let pairs: Vec<_> = log
                                .iter()
                                .skip(start)
                                .copied()
                                .enumerate()
                                .map(|(index, message)| (start + index, message))
                                .collect();

                            (key.clone(), pairs)
                        })
                        .collect()
                };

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

                self.committed_offsets.lock().unwrap().extend(offsets);

                runtime.reply(req, MessageBody::new()).await
            }
            "list_committed_offsets" => {
                let Some(keys): Option<Vec<String>> = req.body.extra.get("keys").and_then(parse)
                else {
                    return done(runtime, req);
                };

                let offsets: HashMap<String, usize> = {
                    let committed_offsets = self.committed_offsets.lock().unwrap();

                    keys.iter()
                        .filter_map(|key| {
                            committed_offsets
                                .get(key)
                                .copied()
                                .map(|offset| (key.clone(), offset))
                        })
                        .collect()
                };

                let offsets = serde_json::to_value(offsets)?;

                let mut response = MessageBody::new();
                response.extra.insert("offsets".to_string(), offsets);

                runtime.reply(req, response).await
            }
            _ => done(runtime, req),
        }
    }
}

fn parse<T: DeserializeOwned>(value: &Value) -> Option<T> {
    serde_json::from_value(value.clone()).ok()
}

fn main() -> Result<()> {
    Runtime::init(async {
        Runtime::new()
            .with_handler(Arc::new(KafkaNode::default()))
            .run()
            .await
    })
}
