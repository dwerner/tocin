use tocin::{transport::Server, Request, Response, Status};

use hello_world::greeter_server::{Greeter, GreeterServer};
use hello_world::{HelloReply, HelloRequest};

pub mod hello_world {
    tocin::include_proto!("helloworld");
}

#[derive(Default)]
pub struct MyGreeter {}

#[tocin::async_trait(?Send)]
impl Greeter for MyGreeter {
    async fn say_hello<'arena>(
        &self,
        arena: &'arena defiant::Arena,
        request: Request<HelloRequest<'arena>>,
    ) -> Result<Response<HelloReply<'arena>>, Status> {
        println!("Got a request from {:?}", request.remote_addr());

        let name = request.into_inner().name;
        let message = arena.alloc_str(&format!("Hello {}!", name));

        let reply = hello_world::HelloReply {
            message,
        };
        Ok(Response::new(reply))
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut runtime = monoio::RuntimeBuilder::<monoio::LegacyDriver>::new()
        .build()
        .expect("Failed to create runtime");

    runtime.block_on(async {
        let addr = "[::1]:50051".parse().unwrap();
        let greeter_service = GreeterServer::new(MyGreeter::default());

        println!("GreeterServer listening on {addr}");

        let server = Server::bind(addr).await?;
        server.serve(greeter_service).await?;

        Ok(())
    })
}
