use std::env;

use dotenv::dotenv;
use futures_util::TryStreamExt;
use tiberius::{Client, Config, Query};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv().ok();
    let tables_str = env::var("TABLES_SYNC").unwrap();
    let tables: Vec<&str> = tables_str.split(",").collect();
    let connection_string_aws = env::var("CONNECTION_STRING_AWS").unwrap();

    let config = Config::from_ado_string(&connection_string_aws)?;
    let tcp = TcpStream::connect(config.get_addr()).await?;
    tcp.set_nodelay(true)?;

    let mut client = Client::connect(config, tcp.compat_write()).await.unwrap();

    let test_table = tables.first().unwrap();
    let test_query = Query::new(format!("select top 1 * from {test_table}"));
    let mut test_stream = test_query.query(&mut client).await?;

    while let Some(item) = test_stream.try_next().await? {
        println!("{:?}", item);
    }

    return Ok(());
}
