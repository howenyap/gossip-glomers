use async_trait::async_trait;
use maelstrom::protocol::Message;
use maelstrom::{Node, Result, Runtime, done};
use std::sync::Arc;

struct EchoNode {}

#[async_trait]
impl Node for EchoNode {
    async fn process(&self, runtime: Runtime, req: Message) -> Result<()> {
        if req.body.typ == "echo" {
            let response = req.body.clone().with_type("echo_ok");

            runtime.reply(req, response).await
        } else {
            done(runtime, req)
        }
    }
}

fn main() -> Result<()> {
    Runtime::init(async {
        Runtime::new()
            .with_handler(Arc::new(EchoNode {}))
            .run()
            .await
    })
}
