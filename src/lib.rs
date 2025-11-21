use std::{
    env,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{Path, Request, State},
    http::{header::AUTHORIZATION, HeaderMap, HeaderValue, StatusCode},
    middleware::{from_fn, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use bcrypt::DEFAULT_COST;
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{postgres::PgListener, Error, FromRow, PgPool};
use tokio::net::TcpListener;
use tower_http::{
    catch_panic::CatchPanicLayer,
    compression::CompressionLayer,
    cors::{AllowOrigin, CorsLayer},
    trace::TraceLayer,
};

#[derive(Serialize)]
pub struct StatusResponse {
    pub status: String,
    pub version: String,
}

#[derive(Serialize, Deserialize)]
pub struct Ticket {
    pub title: String,
    pub description: String,
}

#[derive(Serialize, Deserialize, FromRow)]
pub struct TicketRow {
    pub id: i64,
    pub title: String,
    pub description: String,
}

#[derive(Deserialize)]
pub struct TicketUpdate {
    pub title: Option<String>,
    pub description: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct User {
    pub username: String,
    pub password: String,
}

#[derive(FromRow)]
pub struct UserRow {
    pub id: i64,
    pub username: String,
    pub password: String,
}

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    // We use the multiplexed connection which is clone-friendly
    pub redis_c: redis::aio::MultiplexedConnection,
}

#[derive(thiserror::Error, Debug)]
pub enum AppError {
    #[error("Database Error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("Cache Error: {0}")]
    Redis(#[from] redis::RedisError),

    #[error("JWT Error: {0}")]
    JWTError(#[from] jsonwebtoken::errors::Error),

    #[error("Header Error: {0}")]
    Headers(#[from] axum::http::header::InvalidHeaderValue),

    #[error("Ticket not found with ID: {0}")]
    NotFound(i64),
}

// Magic: Convert our Enum into an Axum Response
impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, error_message) = match &self {
            AppError::Database(_) => (StatusCode::INTERNAL_SERVER_ERROR, "Internal System Error"),
            AppError::Redis(_) => (StatusCode::INTERNAL_SERVER_ERROR, "Cache Error"),
            AppError::JWTError(_) => (StatusCode::INTERNAL_SERVER_ERROR, "Internal System Error"),
            AppError::Headers(_) => (StatusCode::INTERNAL_SERVER_ERROR, "Internal System Error"),
            AppError::NotFound(_) => (StatusCode::NOT_FOUND, "Ticket Not Found"),
        };

        let body = Json(json!({
            "error": error_message,
            "details": self.to_string(),
        }));

        (status, body).into_response()
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct Claims {
    sub: String,
    exp: u64,
}

async fn auth_middleware(
    mut headers: HeaderMap,
    req: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let t = headers.get(AUTHORIZATION);
    if let Some(t) = t {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_required_spec_claims(&["exp", "sub"]);
        let decoded = decode::<Claims>(
            t,
            &DecodingKey::from_secret(env::var("JWT_KEY").unwrap().as_ref()),
            &validation,
        );
        if let Ok(decoded) = decoded {
            let now: std::time::Duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            if decoded.claims.exp < now.as_secs() {
                headers.remove(AUTHORIZATION);
                Err(StatusCode::UNAUTHORIZED)
            } else {
                Ok(next.run(req).await)
            }
        } else {
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

fn public_router() -> Router<AppState> {
    Router::new()
        .route("/", get(root_handler))
        .route("/auth/login", post(login_handler))
}

fn private_router() -> Router<AppState> {
    Router::new()
        .route("/auth/logout", get(logout_handler))
        .route("/tickets", post(create_ticket).get(get_tickets))
        .route("/tickets/:id", get(get_ticket).patch(update_ticket))
        .layer(from_fn(auth_middleware))
}

/*
cache updater is a background task that updates redis based on notifications from the db
*/
pub fn start_cache_updater(state: AppState) {
    let worker_pool = state.db;
    let worker_redis = state.redis_c;
    tokio::spawn(async move {
        cache_updater(worker_pool, worker_redis).await;
    });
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

pub async fn start_api(listener: TcpListener, state: AppState) -> () {
    let _ = axum::serve(
        listener,
        public_router()
            .merge(private_router())
            .layer(CompressionLayer::new().gzip(true))
            .layer(CorsLayer::new().allow_origin(AllowOrigin::any()))
            .layer(CatchPanicLayer::new())
            .layer(TraceLayer::new_for_http())
            .with_state(state),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .unwrap();
}

pub async fn cache_updater(pool: PgPool, mut redis_c: redis::aio::MultiplexedConnection) {
    println!(">> Background Listener Started");
    let mut listener = PgListener::connect_with(&pool).await.unwrap();
    listener.listen("ticket_updates").await.unwrap();

    loop {
        match listener.recv().await {
            Ok(notification) => {
                let payload = notification.payload();
                // Use serde_json to inspect the payload without assuming a shape yet
                let v: Value = serde_json::from_str(payload).unwrap_or(Value::Null);

                if let Some(id) = v.get("id").and_then(|id| id.as_i64()) {
                    let cache_key = format!("ticket:{}", id);

                    println!("received payload: {}", payload);

                    if v.get("overflow").is_some() {
                        // if "overflow" fetch from db
                        let ticket =
                            sqlx::query_as::<_, TicketRow>("SELECT * FROM tickets WHERE id = $1")
                                .bind(id)
                                .fetch_one(&pool)
                                .await;

                        if let Ok(t) = ticket {
                            if let Ok(json) = serde_json::to_string(&t) {
                                let res: Result<bool, redis::RedisError> =
                                    redis_c.set_ex(&cache_key, &json, 60).await;
                                if let Err(res) = res {
                                    eprintln!("failed to update redis {}", res);
                                }
                            }
                        }
                    } else {
                        let res: Result<bool, redis::RedisError> =
                            redis_c.set_ex(&cache_key, payload, 60).await;
                        if let Err(res) = res {
                            eprintln!("failed to update redis {}", res);
                        }
                    }
                }
            }
            Err(e) => println!("Listener Error: {}", e),
        }
    }
}

async fn root_handler() -> Json<StatusResponse> {
    Json(StatusResponse {
        status: "System Online".to_string(),
        version: "0.1.0".to_string(),
    })
}

async fn create_ticket(
    State(state): State<AppState>,
    Json(ticket): Json<Ticket>,
) -> Result<Json<TicketRow>, AppError> {
    let result = sqlx::query_as::<_, TicketRow>(
        "INSERT INTO tickets (title, description) VALUES ($1, $2) RETURNING id, title, description",
    )
    .bind(&ticket.title)
    .bind(&ticket.description)
    .fetch_one(&state.db)
    .await?;

    Ok(Json(result))
}

async fn get_tickets(State(state): State<AppState>) -> Result<Json<Vec<TicketRow>>, AppError> {
    let tickets = sqlx::query_as::<_, TicketRow>("SELECT * FROM tickets")
        .fetch_all(&state.db)
        .await?;
    Ok(Json(tickets))
}

async fn get_ticket(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<TicketRow>, AppError> {
    let mut redis_c = state.redis_c.clone();
    let cache_key = format!("ticket:{}", id);

    // 1. Try Cache
    let cached: Option<String> = redis_c.get(&cache_key).await?;
    if let Some(json_str) = cached {
        println!("found cached");
        let ticket: TicketRow = serde_json::from_str(&json_str).unwrap();
        return Ok(Json(ticket));
    }

    println!("querying db");

    // 2. Try DB
    let ticket = sqlx::query_as::<_, TicketRow>("SELECT * FROM tickets WHERE id = $1")
        .bind(id)
        .fetch_optional(&state.db)
        .await?;

    // 3. Handle Result
    match ticket {
        Some(t) => {
            // Write-back to cache (Cache-Aside)
            let json = serde_json::to_string(&t).unwrap();
            let _: () = redis_c.set_ex(&cache_key, json, 60).await?;
            Ok(Json(t))
        }
        None => Err(AppError::NotFound(id)),
    }
}

async fn update_ticket(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Json(ticket): Json<TicketUpdate>,
) -> Result<Json<TicketRow>, AppError> {
    let query = "UPDATE tickets SET title = COALESCE($2, title), description = COALESCE($3, description) WHERE id = $1 RETURNING id, title, description";

    let result = sqlx::query_as::<_, TicketRow>(query)
        .bind(id)
        .bind(&ticket.title)
        .bind(&ticket.description)
        .fetch_optional(&state.db)
        .await?;

    match result {
        Some(t) => Ok(Json(t)),
        None => Err(AppError::NotFound(id)),
    }
}

async fn login_handler(
    mut headers: HeaderMap,
    State(state): State<AppState>,
    Json(creds): Json<User>,
) -> Result<Json<bool>, AppError> {
    let hash = bcrypt::hash(&creds.password, DEFAULT_COST).unwrap();
    let query = "SELECT * FROM users WHERE username = $1 AND password = $2";
    let res = sqlx::query_as::<_, UserRow>(query)
        .bind(&creds.username)
        .bind(hash)
        .fetch_one(&state.db)
        .await;

    match res {
        Ok(_) => {
            // set header
            let token = encode(
                &Header::default(),
                &Claims {
                    sub: creds.username,
                    exp: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs()
                        + 86400, // a day
                },
                &EncodingKey::from_secret(env::var("JWT_KEY").unwrap().as_ref()),
            )?;
            let header_value = HeaderValue::from_str(token.as_str())?;
            headers.append(AUTHORIZATION, header_value);
            Ok(Json(true))
        }
        Err(e) => {
            if matches!(Error::RowNotFound, e) {
                Ok(Json(false))
            } else {
                Err(AppError::Database(e))
            }
        }
    }
}

async fn logout_handler(mut headers: HeaderMap) -> Result<Json<bool>, AppError> {
    headers.remove(AUTHORIZATION);
    Ok(Json(true))
}
