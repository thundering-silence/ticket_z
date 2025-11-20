use dotenv::dotenv;
use sqlx::PgPool;
use std::env;
use std::net::SocketAddr;
use ticket_z::{cache_updater, create_router, AppState};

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

    // Spawn Background Worker
    let worker_pool = db.clone();
    let worker_redis = redis_conn.clone();
    tokio::spawn(async move {
        cache_updater(worker_pool, worker_redis).await;
    });

    // Start Server
    let state = AppState {
        db,
        redis_c: redis_conn,
    };

    let app = create_router(state);

    // Use 0.0.0.0 for Docker compatibility
    let addr = SocketAddr::from(([0, 0, 0, 0], 3000));
    println!(">> Server listening on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .unwrap();
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
