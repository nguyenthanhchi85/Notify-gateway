//! Excel (.xlsx) exports: notification detail and summary reports.

use super::auth::AdminAuth;
use super::notifications::{Filter, push_filters};
use super::{ApiError, ApiResult, audit};
use crate::state::AppState;
use axum::Router;
use axum::extract::{Query, State};
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use chrono::{DateTime, Local, Utc};
use rust_xlsxwriter::{Color, Format, Workbook, Worksheet, XlsxError};
use serde::Deserialize;
use serde_json::json;
use sqlx::QueryBuilder;
use uuid::Uuid;

const MAX_ROWS: i64 = 200_000;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/reports/notifications.xlsx", get(notifications_xlsx))
        .route("/api/reports/summary.xlsx", get(summary_xlsx))
}

fn xerr(e: XlsxError) -> ApiError {
    ApiError::from(anyhow::anyhow!("xlsx: {e}"))
}

fn ts(t: Option<DateTime<Utc>>) -> String {
    t.map(|t| t.with_timezone(&Local).format("%Y-%m-%d %H:%M:%S").to_string()).unwrap_or_default()
}

fn header_row(ws: &mut Worksheet, cols: &[(&str, f64)]) -> Result<(), XlsxError> {
    let bold = Format::new().set_bold().set_background_color(Color::RGB(0xDDEBF7));
    for (i, (name, width)) in cols.iter().enumerate() {
        ws.write_string_with_format(0, i as u16, *name, &bold)?;
        ws.set_column_width(i as u16, *width)?;
    }
    ws.set_freeze_panes(1, 0)?;
    Ok(())
}

fn xlsx_response(name: String, data: Vec<u8>) -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet".to_string()),
            (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{name}\"")),
        ],
        data,
    )
}

#[derive(sqlx::FromRow)]
struct Row {
    id: Uuid,
    created_at: DateTime<Utc>,
    request_id: String,
    client_code: Option<String>,
    source: String,
    channel: String,
    account_code: Option<String>,
    template_code: Option<String>,
    recipient: String,
    status: String,
    attempts: i32,
    last_error: Option<String>,
    sent_at: Option<DateTime<Utc>>,
    delivery_status: Option<String>,
    delivered_at: Option<DateTime<Utc>>,
    seen_at: Option<DateTime<Utc>>,
    parent_id: Option<Uuid>,
}

async fn notifications_xlsx(State(state): State<AppState>, auth: AdminAuth, Query(f): Query<Filter>) -> ApiResult<impl IntoResponse> {
    let mut qb = QueryBuilder::new(
        "SELECT id, created_at, request_id, client_code, source, channel, account_code, template_code, recipient, status,
                attempts, last_error, sent_at, delivery_status, delivered_at, seen_at, parent_id FROM notifications",
    );
    push_filters(&mut qb, &f);
    qb.push(" ORDER BY created_at DESC LIMIT ").push_bind(MAX_ROWS);
    let rows: Vec<Row> = qb.build_query_as().fetch_all(&state.db).await?;

    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    ws.set_name("Notifications").map_err(xerr)?;
    let cols = [
        ("Thời gian tạo", 20.0), ("ID", 38.0), ("Request ID", 24.0), ("Ứng dụng", 14.0), ("Nguồn", 18.0), ("Kênh", 10.0),
        ("Tài khoản", 16.0), ("Template", 18.0), ("Người nhận", 24.0), ("Trạng thái", 12.0), ("Số lần thử", 10.0),
        ("Lỗi", 40.0), ("Gửi lúc", 20.0), ("Trạng thái giao", 14.0), ("Đã nhận lúc", 20.0), ("Đã xem lúc", 20.0), ("Tin gốc (fallback)", 38.0),
    ];
    header_row(ws, &cols).map_err(xerr)?;
    for (i, r) in rows.iter().enumerate() {
        let row = i as u32 + 1;
        let vals = [
            ts(Some(r.created_at)), r.id.to_string(), r.request_id.clone(), r.client_code.clone().unwrap_or_default(),
            r.source.clone(), r.channel.clone(), r.account_code.clone().unwrap_or_default(),
            r.template_code.clone().unwrap_or_default(), r.recipient.clone(), r.status.clone(),
        ];
        for (c, v) in vals.iter().enumerate() {
            ws.write_string(row, c as u16, v).map_err(xerr)?;
        }
        ws.write_number(row, 10, r.attempts as f64).map_err(xerr)?;
        let rest = [
            r.last_error.clone().unwrap_or_default(), ts(r.sent_at), r.delivery_status.clone().unwrap_or_default(),
            ts(r.delivered_at), ts(r.seen_at), r.parent_id.map(|p| p.to_string()).unwrap_or_default(),
        ];
        for (c, v) in rest.iter().enumerate() {
            ws.write_string(row, 11 + c as u16, v).map_err(xerr)?;
        }
    }
    if !rows.is_empty() {
        ws.autofilter(0, 0, rows.len() as u32, cols.len() as u16 - 1).map_err(xerr)?;
    }
    let data = wb.save_to_buffer().map_err(xerr)?;
    audit(&state, &auth.username, "export", "notifications", None, json!({"rows": rows.len()}), auth.ip).await;
    Ok(xlsx_response(format!("notifications_{}.xlsx", Local::now().format("%Y%m%d_%H%M")), data))
}

#[derive(Deserialize)]
struct Range {
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
}

async fn summary_xlsx(State(state): State<AppState>, auth: AdminAuth, Query(r): Query<Range>) -> ApiResult<impl IntoResponse> {
    let to = r.to.unwrap_or_else(Utc::now);
    let from = r.from.unwrap_or(to - chrono::Duration::days(30));
    let tz = Local::now().offset().local_minus_utc();
    let mut wb = Workbook::new();
    let bold = Format::new().set_bold();
    let pct = Format::new().set_num_format("0.0%");

    // Sheet 1: by day & channel
    #[allow(clippy::type_complexity)]
    let by_day: Vec<(String, String, i64, i64, i64, i64, i64, i64)> = sqlx::query_as(
        "SELECT to_char(created_at + make_interval(secs => $3), 'YYYY-MM-DD') AS d, channel,
                count(*),
                count(*) FILTER (WHERE status = 'sent'),
                count(*) FILTER (WHERE status = 'failed'),
                count(*) FILTER (WHERE status = 'suppressed'),
                count(*) FILTER (WHERE delivery_status IN ('delivered', 'seen')),
                count(*) FILTER (WHERE status IN ('pending', 'retrying', 'processing'))
         FROM notifications WHERE created_at >= $1 AND created_at < $2 GROUP BY 1, 2 ORDER BY 1, 2",
    )
    .bind(from)
    .bind(to)
    .bind(tz as f64)
    .fetch_all(&state.db)
    .await?;
    {
        let ws = wb.add_worksheet();
        ws.set_name("Theo ngày").map_err(xerr)?;
        header_row(ws, &[("Ngày", 12.0), ("Kênh", 10.0), ("Tổng", 10.0), ("Thành công", 12.0), ("Thất bại", 10.0),
            ("Bị chặn", 10.0), ("Đã nhận (DLR)", 14.0), ("Đang xử lý", 12.0), ("Tỷ lệ thành công", 16.0)]).map_err(xerr)?;
        for (i, (d, ch, total, sent, failed, supp, deliv, pend)) in by_day.iter().enumerate() {
            let row = i as u32 + 1;
            ws.write_string(row, 0, d).map_err(xerr)?;
            ws.write_string(row, 1, ch).map_err(xerr)?;
            for (c, v) in [total, sent, failed, supp, deliv, pend].iter().enumerate() {
                ws.write_number(row, 2 + c as u16, **v as f64).map_err(xerr)?;
            }
            let done = sent + failed;
            ws.write_number_with_format(row, 8, if done > 0 { *sent as f64 / done as f64 } else { 0.0 }, &pct).map_err(xerr)?;
        }
    }
    // Sheet 2: by client application, Sheet 3: by account
    for (name, col, label) in [("Theo ứng dụng", "client_code", "Ứng dụng"), ("Theo tài khoản", "account_code", "Tài khoản")] {
        let rows: Vec<(Option<String>, i64, i64, i64, i64)> = sqlx::query_as(&format!(
            "SELECT {col}, count(*), count(*) FILTER (WHERE status = 'sent'), count(*) FILTER (WHERE status = 'failed'),
                    count(*) FILTER (WHERE status = 'suppressed')
             FROM notifications WHERE created_at >= $1 AND created_at < $2 GROUP BY 1 ORDER BY 2 DESC"
        ))
        .bind(from)
        .bind(to)
        .fetch_all(&state.db)
        .await?;
        let ws = wb.add_worksheet();
        ws.set_name(name).map_err(xerr)?;
        header_row(ws, &[(label, 20.0), ("Tổng", 10.0), ("Thành công", 12.0), ("Thất bại", 10.0), ("Bị chặn", 10.0), ("Tỷ lệ thành công", 16.0)])
            .map_err(xerr)?;
        for (i, (k, total, sent, failed, supp)) in rows.iter().enumerate() {
            let row = i as u32 + 1;
            ws.write_string(row, 0, k.as_deref().unwrap_or("(admin/hệ thống)")).map_err(xerr)?;
            for (c, v) in [total, sent, failed, supp].iter().enumerate() {
                ws.write_number(row, 1 + c as u16, **v as f64).map_err(xerr)?;
            }
            let done = sent + failed;
            ws.write_number_with_format(row, 5, if done > 0 { *sent as f64 / done as f64 } else { 0.0 }, &pct).map_err(xerr)?;
        }
    }
    // Sheet 4: top errors
    let errors: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT channel, left(COALESCE(last_error, ''), 200), count(*) FROM notifications
         WHERE created_at >= $1 AND created_at < $2 AND status = 'failed' GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 100",
    )
    .bind(from)
    .bind(to)
    .fetch_all(&state.db)
    .await?;
    {
        let ws = wb.add_worksheet();
        ws.set_name("Lỗi thường gặp").map_err(xerr)?;
        header_row(ws, &[("Kênh", 10.0), ("Lỗi", 80.0), ("Số tin", 10.0)]).map_err(xerr)?;
        for (i, (ch, e, n)) in errors.iter().enumerate() {
            let row = i as u32 + 1;
            ws.write_string(row, 0, ch).map_err(xerr)?;
            ws.write_string(row, 1, e).map_err(xerr)?;
            ws.write_number(row, 2, *n as f64).map_err(xerr)?;
        }
        let r = errors.len() as u32 + 2;
        ws.write_string_with_format(r, 0, "Khoảng thời gian", &bold).map_err(xerr)?;
        ws.write_string(r, 1, format!("{} → {}", ts(Some(from)), ts(Some(to)))).map_err(xerr)?;
    }
    let data = wb.save_to_buffer().map_err(xerr)?;
    audit(&state, &auth.username, "export", "summary", None, json!({"from": from, "to": to}), auth.ip).await;
    Ok(xlsx_response(format!("summary_{}.xlsx", Local::now().format("%Y%m%d")), data))
}
