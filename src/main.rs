use std::collections::{HashMap, HashSet};
use std::env;

use dotenv::dotenv;
use futures_util::TryStreamExt;
use tiberius::time::time::PrimitiveDateTime;
use tiberius::{Client, ColumnData, Config, Query, QueryItem, Row};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

const QUERY_TIME_LIMIT: &str =
    "AND [ModifiedAtNew] BETWEEN '2025-10-06 6:00:00' AND '2025-10-14 15:30:00'";

async fn get_count_table(
    client: &mut Client<Compat<TcpStream>>,
    table_name: &str,
) -> anyhow::Result<Option<i32>> {
    let query = Query::new(format!(
        "select count(*) from [{table_name}] where 1=1 {QUERY_TIME_LIMIT}"
    ));
    let mut result_stream = query.query(client).await?;

    while let Some(item) = result_stream.try_next().await? {
        match item {
            // our first item is the column data always
            QueryItem::Metadata(_meta) => {
                // the first result column info can be handled here
            }
            // ... and from there on from 0..N rows
            QueryItem::Row(row) => {
                return Ok(row.get(0));
            }
        }
    }

    return Ok(None);
}

async fn get_rows(
    client: &mut Client<Compat<TcpStream>>,
    table_name: &str,
) -> anyhow::Result<Vec<Row>> {
    let query = Query::new(format!(
        "select * from [{table_name}] where 1=1 {QUERY_TIME_LIMIT}"
    ));
    let mut result_stream = query.query(client).await?;

    let mut rows: Vec<Row> = Vec::new();
    while let Some(item) = result_stream.try_next().await? {
        match item {
            // our first item is the column data always
            QueryItem::Metadata(_meta) => {
                // the first result column info can be handled here
            }
            // ... and from there on from 0..N rows
            QueryItem::Row(row) => {
                rows.push(row);
            }
        }
    }

    return Ok(rows);
}

async fn get_diff_tables(
    client_first: &mut Client<Compat<TcpStream>>,
    client_second: &mut Client<Compat<TcpStream>>,
    tables: &Vec<&str>,
) -> anyhow::Result<Vec<(String, i32)>> {
    let mut first_tables_count: Vec<(&str, i32)> = Vec::new();
    for table in tables.iter() {
        let count = get_count_table(client_first, table).await?;
        match count {
            Some(count) => first_tables_count.push((table, count)),
            None => panic!("table [{}] count failed", table),
        };
    }
    let mut second_tables_count: Vec<(&str, i32)> = Vec::new();
    for table in tables.iter() {
        let count = get_count_table(client_second, table).await?;
        match count {
            Some(count) => second_tables_count.push((table, count)),
            None => panic!("table [{}] count failed", table),
        };
    }

    if first_tables_count.len() != second_tables_count.len() {
        panic!("tables number does not match");
    }

    return Ok(first_tables_count
        .iter()
        .zip(second_tables_count.iter())
        .filter(|(&(_table_1, count_1), &(_table_2, count_2))| count_1 > count_2)
        .map(|(&(table_1, count_1), &(_table_2, count_2))| (table_1.to_string(), count_1 - count_2))
        .collect());
}

async fn establish_connection(
    connection_string: &str,
) -> anyhow::Result<Client<Compat<TcpStream>>> {
    let mut config = Config::from_ado_string(connection_string)?;
    config.encryption(tiberius::EncryptionLevel::NotSupported);

    let tcp = TcpStream::connect(config.get_addr()).await?;
    tcp.set_nodelay(true)?;

    return Ok(Client::connect(config, tcp.compat_write()).await?);
}

fn row_to_insert(table_name: &str, row: &Row) -> String {
    let mut insert = String::new();
    insert.push_str(format!("INSERT INTO [dbo.{table_name}] (").as_str());

    //let columns: Vec<&str> = row.columns().iter().map(|column| column.name()).collect();
    let mut columns: Vec<&str> = Vec::new();
    let mut values: Vec<String> = Vec::new();
    for (column, value) in row.cells() {
        columns.push(column.name());
        let value = match value {
            ColumnData::U8(Some(v)) => format!("{v}"),
            ColumnData::I16(Some(v)) => format!("{v}"),
            ColumnData::I32(Some(v)) => format!("{v}"),
            ColumnData::I64(Some(v)) => format!("{v}"),
            ColumnData::F32(Some(v)) => format!("{v}"),
            ColumnData::F64(Some(v)) => format!("{v}"),
            ColumnData::Bit(Some(v)) => format!("{v}"),
            ColumnData::String(Some(v)) => format!("'{v}'"),
            ColumnData::Guid(Some(v)) => format!("'{v}'"),
            ColumnData::Binary(Some(v)) => String::from_utf8(v.to_vec()).unwrap(),
            ColumnData::Numeric(Some(v)) => format!("{v}"),
            ColumnData::Xml(Some(v)) => format!("'{v}'"),
            ColumnData::DateTime(Some(v)) => format!("{:?}", v),
            ColumnData::SmallDateTime(Some(_v)) => "SMALL DATETIME".to_string(),
            ColumnData::Time(Some(_v)) => "TIME".to_string(),
            ColumnData::Date(Some(_v)) => "DATE".to_string(),
            ColumnData::DateTime2(Some(v)) => {
                format!("'{}'", PrimitiveDateTime::new(v.date(), v.time()))
            }
            ColumnData::DateTimeOffset(Some(_v)) => "OFFSET".to_string(),
            _ => format!("Null"),
        };
        values.push(format!("{value}"));
    }

    let columns_str = columns.join(", ");
    insert.push_str(&columns_str);

    insert.push_str(") VALUES (");
    let values_str = values.join(", ");
    insert.push_str(&values_str);

    return insert;
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv().ok();
    let tables_str = env::var("TABLES_SYNC")?;
    let tables: Vec<&str> = tables_str.split(",").collect();
    let connection_string_first = env::var("CONNECTION_STRING_FIRST")?;
    let connection_string_second = env::var("CONNECTION_STRING_SECOND")?;

    let mut client_first = establish_connection(&connection_string_first).await?;
    let mut client_second = establish_connection(&connection_string_second).await?;

    //let count_diffs = get_diff_tables(&mut client_first, &mut client_second, &tables).await?;
    //println!("diff {:?}", count_diffs);

    let test_table = "Institution";
    let test_rows_first = get_rows(&mut client_first, &test_table).await?;
    let mut test_private_keys: HashSet<i32> = HashSet::new();
    let test_insert = row_to_insert(&test_table, &test_rows_first.first().unwrap());
    println!("{:?}", test_insert);
    //for row in test_rows_first.iter() {
    //    match row.get("Id") {
    //        Some(id) => test_private_keys.insert(id),
    //        None => panic!("id is not set"),
    //    };
    //}
    //let test_rows_second = get_rows(&mut client_second, &test_table).await?;
    //for row in test_rows_second.iter() {
    //    match row.get("Id") {
    //        Some(id) => {
    //            test_private_keys.remove(&id);
    //        }
    //        None => panic!("id is not set"),
    //    };
    //}
    //
    //if test_private_keys.len() != 0 {
    //    panic!("missing keys in table {:?}", test_private_keys);
    //}

    return Ok(());
}
