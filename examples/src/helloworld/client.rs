use hello_world::greeter_client::GreeterClient;
use hello_world::HelloRequest;

pub mod hello_world {
    tocin::include_proto!("helloworld");
}

#[monoio::main(timer_enabled = true)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arena = defiant::Arena::new();

    let mut client = GreeterClient::connect(&arena, "http://[::1]:50051").await?;

    let request = tocin::Request::new(HelloRequest {
        name: "Tocin",
    });

    let response = client.say_hello(request).await?;

    println!("RESPONSE={response:?}");

    Ok(())
}
