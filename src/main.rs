use dotenv::dotenv;
use sqlx::PgPool;
use std::env;
use std::net::SocketAddr;
use ticket_z::{start_api, start_cache_updater, AppState};

#[tokio::main]
async fn main() {
    dotenv().ok();

    // DB Setup
    // (Assuming env vars are set, or use your manual connect options from before)
    let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let db = PgPool::connect(&database_url).await.unwrap();

    // Run migrations on startup
    sqlx::migrate!("./migrations")
        .run(&db)
        .await
        .expect("Failed to run migrations");

    // Redis Setup
    let redis_url = env::var("REDIS_URL").unwrap_or("redis://127.0.0.1/".to_string());
    let redis_client = redis::Client::open(redis_url).unwrap();
    let redis_conn = redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();

    // Start Server
    let state = AppState {
        db,
        redis_c: redis_conn,
        jwt_secret: env::var("JWT_SECRET").unwrap(),
    };

    start_cache_updater(state.clone());
    let addr = SocketAddr::from(([0, 0, 0, 0], 3000));
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    start_api(listener, state).await;
}
