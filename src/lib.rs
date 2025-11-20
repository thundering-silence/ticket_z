use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use redis::{AsyncCommands, RedisError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{postgres::PgListener, FromRow, PgPool, Postgres};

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

    #[error("Ticket not found with ID: {0}")]
    NotFound(i64),
}

// Magic: Convert our Enum into an Axum Response
impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, error_message) = match &self {
            AppError::Database(_) => (StatusCode::INTERNAL_SERVER_ERROR, "Internal System Error"),
            AppError::Redis(_) => (StatusCode::INTERNAL_SERVER_ERROR, "Cache Error"),
            AppError::NotFound(_) => (StatusCode::NOT_FOUND, "Ticket Not Found"),
        };

        let body = Json(json!({
            "error": error_message,
            "details": self.to_string(),
        }));

        (status, body).into_response()
    }
}

pub fn create_router(state: AppState) -> Router {
    Router::new()
        .route("/", get(root_handler))
        .route("/tickets", post(create_ticket).get(get_tickets))
        .route("/tickets/:id", get(get_ticket).patch(update_ticket))
        .with_state(state)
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

                    if v.get("overflow").is_some() {
                        // if "overflow" fetch from db
                        let ticket =
                            sqlx::query_as::<_, TicketRow>("SELECT * FROM tickets WHERE id = $1")
                                .bind(id)
                                .fetch_one(&pool)
                                .await;

                        if let Ok(t) = ticket {
                            if let Ok(json) = serde_json::to_string(&t) {
                                let r_err = redis_c
                                    .set_ex::<&std::string::String, &str, u64>(
                                        &cache_key, &json, 60,
                                    )
                                    .await
                                    .is_err();
                                if r_err {
                                    println!("failed to update cache for id:{}", id)
                                }
                            }
                        }
                    } else {
                        let r_err = redis_c
                            .set_ex::<&std::string::String, &str, u64>(&cache_key, payload, 60)
                            .await
                            .is_err();
                        if r_err {
                            if r_err {
                                println!("failed to update cache for id:{}", id)
                            }
                        }
                    }
                }
            }
            Err(e) => println!("Listener Error: {}", e),
        }
    }
}

// ==========================================
// 6. Handlers
// ==========================================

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
        let ticket: TicketRow = serde_json::from_str(&json_str).unwrap();
        return Ok(Json(ticket));
    }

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
