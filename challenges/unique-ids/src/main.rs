use async_trait::async_trait;
use maelstrom::protocol::Message;
use maelstrom::{Node, Result, Runtime, done};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
struct UniqueIdNode {
    counter: AtomicU64,
}

#[async_trait]
impl Node for UniqueIdNode {
    async fn process(&self, runtime: Runtime, req: Message) -> Result<()> {
        if req.body.typ == "generate" {
            let mut response = req.body.clone().with_type("generate_ok");
            let count = self.counter.fetch_add(1, Ordering::Relaxed);
            let id = format!("{}-{}", req.dest, count);

            response.extra.insert("id".to_string(), id.into());

            runtime.reply(req, response).await
        } else {
            done(runtime, req)
        }
    }
}

fn main() -> Result<()> {
    Runtime::init(async {
        Runtime::new()
            .with_handler(Arc::new(UniqueIdNode::default()))
            .run()
            .await
    })
}
