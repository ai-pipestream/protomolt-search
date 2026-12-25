//! Moved from `placement_plan.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_optional_filter_narrows_the_dry_run() {
    let (coordinator, _handles) = cluster().await;
    let response = plan(&coordinator, &tree(), "court == \"ca9\"")
        .await
        .unwrap();
    check(&response, &expected(|r| r.court == "ca9"));
    let response = plan(&coordinator, &tree(), "!has(year)").await.unwrap();
    check(&response, &expected(|r| r.year.is_none()));
}
