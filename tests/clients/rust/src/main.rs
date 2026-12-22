//! Official Rust client (gRPC). usage: client-test <url> [api key]
use ::qdrant_client::qdrant::*;
use ::qdrant_client::{Payload, Qdrant};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let mut config = Qdrant::from_url(&args[1]);
    config.set_api_key(args.get(2).map_or("", |k| k));
    let c = config.build()?;
    let name = "rust_client";
    c.delete_collection(name).await?;
    let vectors = VectorParamsBuilder::new(2, Distance::Euclid);
    c.create_collection(CreateCollectionBuilder::new(name).vectors_config(vectors)).await?;
    let points: Vec<PointStruct> = (0..50u64)
        .map(|i| {
            let mut p = Payload::new();
            p.insert("n", i as i64);
            PointStruct::new(i, vec![i as f32, 0.0], p)
        })
        .collect();
    c.upsert_points(UpsertPointsBuilder::new(name, points).wait(true)).await?;
    let filter = Filter::must([Condition::range("n", Range { gte: Some(10.0), ..Default::default() })]);
    let q = QueryPointsBuilder::new(name).query(vec![3.0, 0.0]).limit(2).filter(filter).with_payload(true);
    let r = c.query(q).await?.result;
    assert_eq!(r.len(), 2);
    assert_eq!(r[0].score, 7.0);
    assert_eq!(r[0].payload["n"].as_integer(), Some(10));
    let page = c.scroll(ScrollPointsBuilder::new(name).limit(20)).await?;
    assert_eq!((page.result.len(), page.next_page_offset), (20, Some(20u64.into())));
    let s = c.create_snapshot(name).await?.snapshot_description.unwrap();
    assert_eq!(c.list_snapshots(name).await?.snapshot_descriptions.len(), 1);
    c.delete_snapshot(DeleteSnapshotRequestBuilder::new(name, s.name)).await?;
    assert_eq!(c.collection_info(name).await?.result.unwrap().points_count, Some(50));
    c.delete_collection(name).await?;
    println!("rust client ok");
    Ok(())
}
