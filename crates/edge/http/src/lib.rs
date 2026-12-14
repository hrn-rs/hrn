//! Outbound HTTP/HTTPS client (`hyper` + `rustls` + OS native certificate store),
//! streaming SSE frame parser, authenticated sealing/redaction, WebSocket client, and
//! unbypassable ToS/SSRF `guard`.

mod client;
pub mod guard;
pub mod redact;
pub mod seal;
pub mod sse;
pub mod ws;
mod ws_client;
mod ws_frame;

pub use client::{HttpClient, HttpResponse, SseStream, StreamReply};
pub use redact::{redact_json, redact_text};
pub use seal::{
    CollabLink, ct_eq, decode_key, encode_key, format_share_url, generate_key, generate_room_id,
    is_valid_id, parse_share_url, seal, unseal, unseal_with_limit,
};
pub use sse::{SseEvent, SseParser};
pub use ws::{
    DEFAULT_MAX_WS_MESSAGE_BYTES, UpgradedWsReader, UpgradedWsStream, UpgradedWsWriter, WsCodec,
    WsCodecReader, WsCodecWriter, WsConfig, WsEvent, WsFrame, WsMessage, WsOpcode, WsReader,
    WsRole, WsStream, WsWriter, connect_loopback_ws, connect_ws, connect_ws_timeout,
    loopback_http_get, split_upgraded_ws, ws_accept_key, ws_upgrade_response,
};
pub use ws_client::{
    CLOSE_ABNORMAL, CLOSE_NO_STATUS, WsClient, WsClientReader, WsClientWriter, WsMsg, WsMsgReader,
    connect_ws_client, is_too_large, send_close_code,
};
