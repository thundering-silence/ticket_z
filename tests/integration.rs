use std::{thread::sleep, time::Duration};

use sqlx::{postgres::PgPoolOptions, PgPool};
use testcontainers_modules::{
    postgres::Postgres,
    redis::Redis,
    testcontainers::{runners::AsyncRunner, ContainerAsync},
};
use ticket_z::{cache_updater, AppState};
use tokio::net::TcpListener;

struct TestContext {
    db_pool: PgPool,
    redis_client: redis::Client,
    // We hold these to prevent them from being dropped/killed
    _postgres_container: ContainerAsync<Postgres>,
    _redis_container: ContainerAsync<Redis>,
}

async fn setup() -> TestContext {
    let postgres_container = Postgres::default().start().await.unwrap();
    let db_host = postgres_container.get_host().await.unwrap();
    let db_port = postgres_container.get_host_port_ipv4(5432).await.unwrap();

    let db_url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        db_host, db_port
    );

    let redis_container = Redis::default().start().await.unwrap();
    let redis_host = redis_container.get_host().await.unwrap();
    let redis_port = redis_container.get_host_port_ipv4(6379).await.unwrap();
    let redis_url = format!("redis://{}:{}/", redis_host, redis_port);

    let pool = PgPoolOptions::new().connect(&db_url).await.unwrap();

    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .expect("Failed to migrate test DB");

    let client = redis::Client::open(redis_url).unwrap();

    TestContext {
        db_pool: pool,
        redis_client: client,
        _postgres_container: postgres_container,
        _redis_container: redis_container,
    }
}

#[tokio::test]
async fn test_create_and_get_ticket() {
    // 1. Spin up infrastructure
    let ctx = setup().await;

    // 2. Create App State
    let redis_conn = ctx
        .redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let state = AppState {
        db: ctx.db_pool.clone(),
        redis_c: redis_conn,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let address = format!("http://127.0.0.1:{}", port);

    let app = ticket_z::create_router(state);
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // 4. The Client (Reqwest)
    let client = reqwest::Client::new();

    // TEST A: Create a Ticket
    let response = client
        .post(format!("{}/tickets", address))
        .json(&serde_json::json!({
            "title": "Integration Test",
            "description": "Testing with Docker"
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    let created_ticket: serde_json::Value = response.json().await.unwrap();
    let id = created_ticket.get("id").unwrap().as_i64().unwrap();

    let response = client
        .get(format!("{}/tickets/{}", address, id))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    let fetched_ticket: serde_json::Value = response.json().await.unwrap();
    assert_eq!(fetched_ticket["title"], "Integration Test");
}

#[tokio::test]
async fn test_update_and_get_ticket() {
    let ctx = setup().await;

    let redis_conn = ctx
        .redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();

    let worker_redis = redis_conn.clone();
    let state = AppState {
        db: ctx.db_pool.clone(),
        redis_c: redis_conn,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let address = format!("http://127.0.0.1:{}", port);

    let app = ticket_z::create_router(state); // Assuming you extracted router logic
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = reqwest::Client::new();

    let response = client
        .post(format!("{}/tickets", address))
        .json(&serde_json::json!({
            "title": "Integration Test",
            "description": "Testing with Docker"
        }))
        .send()
        .await
        .unwrap();

    let created_ticket: serde_json::Value = response.json().await.unwrap();
    let id = created_ticket.get("id").unwrap().as_i64().unwrap();

    let response = client
        .get(format!("{}/tickets/{}", address, id))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    let fetched_ticket: serde_json::Value = response.json().await.unwrap();
    assert_eq!(fetched_ticket["title"], "Integration Test");

    let response = client
        .patch(format!("{}/tickets/{}", address, id))
        .json(&serde_json::json!({
            "id": id,
            "title": "updated title",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let fetched_ticket: serde_json::Value = response.json().await.unwrap();
    assert_eq!(fetched_ticket["title"], "updated title");
    assert_eq!(fetched_ticket["description"], "Testing with Docker");

    let response = client
        .patch(format!("{}/tickets/{}", address, id))
        .json(&serde_json::json!({
            "id": id,
            "description": "updated description",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let fetched_ticket: serde_json::Value = response.json().await.unwrap();
    assert_eq!(fetched_ticket["title"], "updated title");
    assert_eq!(fetched_ticket["description"], "updated description");

    tokio::time::sleep(Duration::from_secs(2)).await;

    let response = client
        .get(format!("{}/tickets/{}", address, id))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    let fetched_ticket: serde_json::Value = response.json().await.unwrap();
    println!("{}", fetched_ticket);
    assert_eq!(fetched_ticket["title"], "updated title");
    assert_eq!(fetched_ticket["description"], "updated description");
}
