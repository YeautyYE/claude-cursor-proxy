//! Answer Claude Code background-agent progress summaries locally.
//!
//! In interactive sessions Claude Code forks every running sub-agent's
//! conversation about every 30 seconds (`querySource: agent_summary`) and asks
//! for a 3-5 word progress label. The fork reuses the sub-agent's session and
//! agent id, so on Cursor it lands in the sub-agent's live-run slot: it starts
//! a fresh Run that supersedes the sub-agent's real Run, and the sub-agent's
//! next request then fails with a cancelled or ambiguous live run. The label is
//! only shown in Claude Code's task list, so it is derived here from the
//! sub-agent's latest tool call instead of dispatching a Cursor Run at all.

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::stream;
use http::StatusCode;
use serde_json::Value;
use std::convert::Infallible;

use crate::anthropic::schema::MessagesRequest;
use crate::providers::cursor::sse::{
    EVENT_CONTENT_BLOCK_DELTA, EVENT_CONTENT_BLOCK_START, EVENT_CONTENT_BLOCK_STOP,
    EVENT_MESSAGE_DELTA, EVENT_MESSAGE_START, EVENT_MESSAGE_STOP, format_sse_event_bytes,
};

const SUMMARY_PROMPT_PREFIX: &str = "Describe your most recent action in 3-5 words";
const SUMMARY_PROMPT_MARKERS: [&str; 2] = ["present tense", "Do not use tools"];
const FALLBACK_LABEL: &str = "Working on task";

/// True when the final user message is Claude Code's agent-summary prompt.
pub fn is_agent_summary_request(body: &MessagesRequest) -> bool {
    let Some(last) = body.messages.last() else {
        return false;
    };
    if last.role != "user" {
        return false;
    }
    if let Some(blocks) = last.content.as_array()
        && blocks
            .iter()
            .any(|block| block.get("type").and_then(Value::as_str) == Some("tool_result"))
    {
        return false;
    }
    text_parts(&last.content).iter().any(|text| {
        let trimmed = text.trim_start();
        trimmed.starts_with(SUMMARY_PROMPT_PREFIX)
            && SUMMARY_PROMPT_MARKERS
                .iter()
                .any(|marker| trimmed.contains(marker))
    })
}

/// A present-tense label for the sub-agent's latest tool call.
pub fn agent_summary_label(body: &MessagesRequest) -> String {
    body.messages
        .iter()
        .rev()
        .filter(|message| message.role == "assistant")
        .find_map(|message| {
            message
                .content
                .as_array()?
                .iter()
                .rev()
                .find(|block| block.get("type").and_then(Value::as_str) == Some("tool_use"))
                .map(label_for_tool_use)
        })
        .unwrap_or_else(|| FALLBACK_LABEL.to_string())
}

fn text_parts(content: &Value) -> Vec<&str> {
    match content {
        Value::String(text) => vec![text.as_str()],
        Value::Array(blocks) => blocks
            .iter()
            .filter(|block| block.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|block| block.get("text").and_then(Value::as_str))
            .collect(),
        _ => Vec::new(),
    }
}

fn label_for_tool_use(block: &Value) -> String {
    let name = block.get("name").and_then(Value::as_str).unwrap_or("");
    let input = block.get("input").unwrap_or(&Value::Null);
    let field = |key: &str| {
        input
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    let file = || {
        field("file_path")
            .or_else(|| field("notebook_path"))
            .map(basename)
            .and_then(sanitize_and_clip)
    };
    let label = match name {
        "Read" => file().map(|f| format!("Reading {f}")),
        "Edit" | "MultiEdit" | "NotebookEdit" => file().map(|f| format!("Editing {f}")),
        "Write" => file().map(|f| format!("Writing {f}")),
        "Grep" => field("pattern")
            .and_then(sanitize_and_clip)
            .map(|p| format!("Searching for {p}")),
        "Glob" => field("pattern")
            .and_then(sanitize_and_clip)
            .map(|p| format!("Finding files {p}")),
        "Bash" => field("command")
            .and_then(|c| c.split_whitespace().next())
            .map(basename)
            .and_then(sanitize_and_clip)
            .map(|c| format!("Running {c}")),
        "WebFetch" | "WebSearch" => Some("Researching on the web".to_string()),
        "" => None,
        other => sanitize_and_clip(other).map(|o| format!("Running {o}")),
    };
    label.unwrap_or_else(|| FALLBACK_LABEL.to_string())
}

fn basename(path: &str) -> &str {
    path.rsplit(['/', '\\'])
        .find(|part| !part.is_empty())
        .unwrap_or(path)
}

fn sanitize_and_clip(text: &str) -> Option<String> {
    const MAX_CHARS: usize = 32;
    let cleaned: String = text
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.chars().count() <= MAX_CHARS {
        Some(trimmed.to_string())
    } else {
        let head: String = trimmed.chars().take(MAX_CHARS).collect();
        Some(format!("{head}…"))
    }
}

pub fn agent_summary_response(
    message_id: String,
    model: String,
    label: String,
    stream: bool,
) -> Response {
    let output_tokens = (label.len() / 4).max(1);
    if !stream {
        let body = serde_json::json!({
            "id": message_id,
            "type": "message",
            "role": "assistant",
            "model": model,
            "content": [{"type": "text", "text": label}],
            "stop_reason": "end_turn",
            "stop_sequence": null,
            "usage": {"input_tokens": 0, "output_tokens": output_tokens}
        });
        return (StatusCode::OK, axum::Json(body)).into_response();
    }
    let events = [
        (
            EVENT_MESSAGE_START,
            serde_json::json!({
                "type": "message_start",
                "message": {
                    "id": message_id,
                    "type": "message",
                    "role": "assistant",
                    "model": model,
                    "content": [],
                    "stop_reason": null,
                    "stop_sequence": null,
                    "usage": {"input_tokens": 0, "output_tokens": 0}
                }
            }),
        ),
        (
            EVENT_CONTENT_BLOCK_START,
            serde_json::json!({
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""}
            }),
        ),
        (
            EVENT_CONTENT_BLOCK_DELTA,
            serde_json::json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": label}
            }),
        ),
        (
            EVENT_CONTENT_BLOCK_STOP,
            serde_json::json!({"type": "content_block_stop", "index": 0}),
        ),
        (
            EVENT_MESSAGE_DELTA,
            serde_json::json!({
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                "usage": {"output_tokens": output_tokens}
            }),
        ),
        (
            EVENT_MESSAGE_STOP,
            serde_json::json!({"type": "message_stop"}),
        ),
    ];
    let frames: Vec<Bytes> = events
        .iter()
        .map(|(event, data)| Bytes::from(format_sse_event_bytes(event, data)))
        .collect();
    let mut response = Body::from_stream(stream::iter(
        frames.into_iter().map(Ok::<Bytes, Infallible>),
    ))
    .into_response();
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("text/event-stream"),
    );
    response.headers_mut().insert(
        http::header::CACHE_CONTROL,
        http::HeaderValue::from_static("no-cache"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::anthropic::schema::Message;

    fn request(messages: Vec<Message>) -> MessagesRequest {
        MessagesRequest {
            model: Some("gemini-4-neon-high".into()),
            max_tokens: None,
            messages,
            stream: true,
            extra: serde_json::Map::new(),
        }
    }

    fn message(role: &str, content: Value) -> Message {
        Message {
            role: role.into(),
            content,
        }
    }

    const PROMPT: &str = "Describe your most recent action in 3-5 words using present tense (-ing). Name the file or function, not the branch. Do not use tools.\n\nGood: \"Reading runAgent.ts\"";

    #[test]
    fn detects_summary_prompt_as_string_or_text_block() {
        assert!(is_agent_summary_request(&request(vec![message(
            "user",
            Value::String(PROMPT.into())
        )])));
        assert!(is_agent_summary_request(&request(vec![message(
            "user",
            serde_json::json!([{"type": "text", "text": PROMPT}])
        )])));
    }

    #[test]
    fn ignores_ordinary_and_tool_result_turns() {
        assert!(!is_agent_summary_request(&request(vec![message(
            "user",
            Value::String("Review the article for AI tone".into())
        )])));
        assert!(!is_agent_summary_request(&request(vec![message(
            "user",
            serde_json::json!([{"type": "tool_result", "tool_use_id": "t1", "content": PROMPT}])
        )])));
        assert!(!is_agent_summary_request(&request(vec![
            message("user", Value::String(PROMPT.into())),
            message("assistant", Value::String("Reading a.md".into())),
        ])));
        assert!(!is_agent_summary_request(&request(vec![])));
    }

    #[test]
    fn labels_latest_tool_use() {
        let body = request(vec![
            message(
                "assistant",
                serde_json::json!([
                    {"type": "tool_use", "id": "a", "name": "Bash", "input": {"command": "ls -la"}}
                ]),
            ),
            message(
                "user",
                serde_json::json!([{"type": "tool_result", "tool_use_id": "a", "content": "x"}]),
            ),
            message(
                "assistant",
                serde_json::json!([
                    {"type": "thinking", "thinking": "…"},
                    {"type": "tool_use", "id": "b", "name": "Read", "input": {"file_path": "/a/b/article.md"}},
                    {"type": "tool_use", "id": "c", "name": "Read", "input": {"file_path": "/a/images/menubar.jpg"}}
                ]),
            ),
            message(
                "user",
                serde_json::json!([{"type": "tool_result", "tool_use_id": "c", "content": "x"}]),
            ),
            message("user", Value::String(PROMPT.into())),
        ]);
        assert_eq!(agent_summary_label(&body), "Reading menubar.jpg");
    }

    #[test]
    fn labels_cover_common_tools_and_fallback() {
        let label = |name: &str, input: Value| {
            label_for_tool_use(
                &serde_json::json!({"type": "tool_use", "name": name, "input": input}),
            )
        };
        assert_eq!(
            label(
                "Bash",
                serde_json::json!({"command": "/usr/bin/python3 -I x.py"})
            ),
            "Running python3"
        );
        assert_eq!(
            label("Edit", serde_json::json!({"file_path": "src/lib.rs"})),
            "Editing lib.rs"
        );
        assert_eq!(
            label(
                "Grep",
                serde_json::json!({"pattern": "pending native tools"})
            ),
            "Searching for pending native tools"
        );
        assert_eq!(
            label("ToolSearch", serde_json::json!({})),
            "Running ToolSearch"
        );
        assert_eq!(label("Read", serde_json::json!({})), FALLBACK_LABEL);
        assert_eq!(
            label("Read", serde_json::json!({"file_path": ""})),
            FALLBACK_LABEL
        );
        assert_eq!(
            label(
                "Edit",
                serde_json::json!({"file_path": "   ", "notebook_path": r"C:\repo\nb.ipynb"})
            ),
            "Editing nb.ipynb"
        );
        assert_eq!(
            label("Grep", serde_json::json!({"pattern": "   "})),
            FALLBACK_LABEL
        );
        assert_eq!(
            label("Glob", serde_json::json!({"pattern": ""})),
            FALLBACK_LABEL
        );
        assert_eq!(
            label("Bash", serde_json::json!({"command": "\n\t"})),
            FALLBACK_LABEL
        );
        assert_eq!(
            label(
                "Read",
                serde_json::json!({"file_path": "dir\\sub\\file.rs"})
            ),
            "Reading file.rs"
        );
        assert_eq!(
            label("mcp__srv__tool", serde_json::json!({})),
            "Running mcp__srv__tool"
        );
        assert_eq!(label("", serde_json::json!({})), FALLBACK_LABEL);
        assert_eq!(
            label("Write", serde_json::json!({"file_path": "a\nb\rc.rs"})),
            "Writing a b c.rs"
        );
        let long_utf8 = "中".repeat(40);
        let expected_utf8 = format!("Searching for {}…", "中".repeat(32));
        assert_eq!(
            label("Grep", serde_json::json!({"pattern": long_utf8})),
            expected_utf8
        );
        let long_tool = format!("mcp__{}", "x".repeat(40));
        assert_eq!(
            label(&long_tool, serde_json::json!({})),
            format!(
                "Running {}…",
                long_tool.chars().take(32).collect::<String>()
            )
        );
        assert_eq!(
            agent_summary_label(&request(vec![message(
                "user",
                Value::String(PROMPT.into())
            )])),
            FALLBACK_LABEL
        );
    }

    #[test]
    fn rejects_mixed_tool_result_or_prefix_only_prompt() {
        assert!(!is_agent_summary_request(&request(vec![message(
            "user",
            serde_json::json!([
                {"type": "tool_result", "tool_use_id": "t1", "content": "ok"},
                {"type": "text", "text": PROMPT}
            ])
        )])));
        assert!(!is_agent_summary_request(&request(vec![message(
            "user",
            Value::String("Describe your most recent action in 3-5 words please.".into())
        )])));
    }

    #[tokio::test]
    async fn agent_summary_response_emits_valid_json_and_sse() {
        let json_resp = agent_summary_response(
            "msg_test_1".into(),
            "claude-sonnet-4".into(),
            "Reading lib.rs".into(),
            false,
        );
        assert_eq!(json_resp.status(), StatusCode::OK);
        let json_bytes = axum::body::to_bytes(json_resp.into_body(), 1024 * 64)
            .await
            .expect("read json body");
        let parsed: Value = serde_json::from_slice(&json_bytes).expect("parse json");
        assert_eq!(parsed["id"], "msg_test_1");
        assert_eq!(parsed["type"], "message");
        assert_eq!(parsed["role"], "assistant");
        assert_eq!(parsed["model"], "claude-sonnet-4");
        assert_eq!(parsed["content"][0]["type"], "text");
        assert_eq!(parsed["content"][0]["text"], "Reading lib.rs");
        assert_eq!(parsed["stop_reason"], "end_turn");
        assert!(parsed["stop_sequence"].is_null());
        assert_eq!(parsed["usage"]["input_tokens"], 0);
        assert_eq!(parsed["usage"]["output_tokens"], 3);

        let sse_resp = agent_summary_response(
            "msg_test_2".into(),
            "claude-sonnet-4".into(),
            "Editing mod.rs".into(),
            true,
        );
        assert_eq!(sse_resp.status(), StatusCode::OK);
        assert_eq!(
            sse_resp.headers().get(http::header::CONTENT_TYPE).unwrap(),
            "text/event-stream"
        );
        assert_eq!(
            sse_resp.headers().get(http::header::CACHE_CONTROL).unwrap(),
            "no-cache"
        );
        let sse_bytes = axum::body::to_bytes(sse_resp.into_body(), 1024 * 64)
            .await
            .expect("read sse body");
        let sse_text = String::from_utf8(sse_bytes.to_vec()).expect("utf8 sse");
        for event in [
            EVENT_MESSAGE_START,
            EVENT_CONTENT_BLOCK_START,
            EVENT_CONTENT_BLOCK_DELTA,
            EVENT_CONTENT_BLOCK_STOP,
            EVENT_MESSAGE_DELTA,
            EVENT_MESSAGE_STOP,
        ] {
            assert!(
                sse_text.contains(&format!("event: {event}\n")),
                "missing SSE event {event} in: {sse_text}"
            );
        }
        assert!(sse_text.contains("\"text\":\"Editing mod.rs\""));
        assert!(sse_text.contains("\"stop_reason\":\"end_turn\""));
    }
}
