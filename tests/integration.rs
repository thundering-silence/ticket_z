use std::{thread::sleep, time::Duration};

use axum::http::{header::AUTHORIZATION, StatusCode};
use axum_test::TestServer;
use sqlx::{postgres::PgPoolOptions, PgPool};
use testcontainers_modules::{
    postgres::Postgres,
    redis::Redis,
    testcontainers::{runners::AsyncRunner, ContainerAsync},
};
use ticket_z::{AppState, TicketRow};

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
async fn test_create_and_login_ok() {
    let ctx = setup().await;

    let redis_conn = ctx
        .redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let state = AppState {
        db: ctx.db_pool.clone(),
        redis_c: redis_conn,
        jwt_secret: "test-secret".to_string(),
    };

    let cloned_state = state.clone();

    let app = ticket_z::make_router(state);
    let server = TestServer::new(app).unwrap();

    let mut response = server
        .post(&"/users")
        .json(&serde_json::json!({
            "username": "me@example.com",
            "password": "password"
        }))
        .await;

    response.assert_status(StatusCode::OK);

    response = server
        .post(&"/auth/login")
        .json(&serde_json::json!({
            "username": "me@example.com",
            "password": "password"
        }))
        .await;

    response.assert_status_ok();
    assert!(response.json::<String>().is_empty() == false);
}

#[tokio::test]
async fn test_create_and_login_fail() {
    let ctx = setup().await;

    let redis_conn = ctx
        .redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let state = AppState {
        db: ctx.db_pool.clone(),
        redis_c: redis_conn,
        jwt_secret: "test-secret".to_string(),
    };

    let app = ticket_z::make_router(state);
    let server = TestServer::new(app).unwrap();

    let mut response = server
        .post(&"/users")
        .json(&serde_json::json!({
            "username": "me@example.com",
            "password": "password"
        }))
        .await;

    response.assert_status(StatusCode::OK);

    response = server
        .post(&"/auth/login")
        .json(&serde_json::json!({
            "username": "me@example.com",
            "password": "mfenflkenf"
        }))
        .await;

    response.assert_status_bad_request();
}

#[tokio::test]
async fn test_ticket_lifecycle_ok() {
    let ctx = setup().await;

    let redis_conn = ctx
        .redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let state = AppState {
        db: ctx.db_pool.clone(),
        redis_c: redis_conn,
        jwt_secret: "test-secret".to_string(),
    };

    let app = ticket_z::make_router(state);
    let server = TestServer::new(app).unwrap();

    let mut response = server
        .post(&"/users")
        .json(&serde_json::json!({
            "username": "me@example.com",
            "password": "password"
        }))
        .await;

    response.assert_status(StatusCode::OK);

    response = server
        .post(&"/auth/login")
        .json(&serde_json::json!({
            "username": "me@example.com",
            "password": "password"
        }))
        .await;

    response.assert_status(StatusCode::OK);
    // inspect headers
    let token: String = response.json();
    println!("{}", token);

    // Create
    response = server
        .post(&"/tickets")
        .add_header(AUTHORIZATION, format!("Bearer {}", token))
        .json(&serde_json::json!({
            "title": "Integration Test",
            "description": "Testing with Docker"
        }))
        .await;
    println!("{}", response.text());
    response.assert_status(StatusCode::OK);

    let created_ticket: serde_json::Value = response.json();
    let id = created_ticket.get("id").unwrap().as_i64().unwrap();

    response = server
        .get(format!("/tickets/{}", id).as_ref())
        .add_header(AUTHORIZATION, format!("Bearer {}", token))
        .await;

    response.assert_status(StatusCode::OK);

    let fetched_ticket: serde_json::Value = response.json();
    assert_eq!(fetched_ticket["title"], "Integration Test");

    // Update title
    response = server
        .patch(&format!("/tickets/{}", id))
        .add_header(AUTHORIZATION, format!("Bearer {}", token))
        .json(&serde_json::json!({
            "id": id,
            "title": "updated title",
        }))
        .await;

    response.assert_status_ok();
    let fetched_ticket = response.json::<TicketRow>();
    assert_eq!(fetched_ticket.title, "updated title");
    assert_eq!(fetched_ticket.description, "Testing with Docker");

    // Update description
    response = server
        .patch(&format!("/tickets/{}", id))
        .add_header(AUTHORIZATION, format!("Bearer {}", token))
        .json(&serde_json::json!({
            "id": id,
            "description": "updated description",
        }))
        .await;

    response.assert_status_ok();
    let fetched_ticket = response.json::<TicketRow>();
    assert_eq!(fetched_ticket.title, "updated title");
    assert_eq!(fetched_ticket.description, "updated description");

    // check cache updates
    response = server.get(&format!("/tickets/{}", id)).await;
    response.assert_status_ok();
    let fetched_ticket = response.json::<TicketRow>();
    println!("{:?}", fetched_ticket);
    assert_eq!(fetched_ticket.title, "updated title");
    assert_eq!(fetched_ticket.description, "updated description");
}

#[tokio::test]
async fn test_create_and_get_ticket_unauth() {
    let ctx = setup().await;

    let redis_conn = ctx
        .redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let state = AppState {
        db: ctx.db_pool.clone(),
        redis_c: redis_conn,
        jwt_secret: "test-secret".to_string(),
    };

    let app = ticket_z::make_router(state);
    let server = TestServer::new(app).unwrap();

    // no bearer token passed
    let response = server
        .post(&"/tickets")
        .json(&serde_json::json!({
            "title": "Integration Test",
            "description": "Testing with Docker"
        }))
        .await;
    response.assert_status(StatusCode::UNAUTHORIZED);
}
