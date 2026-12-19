use std::time::Duration;

use anyhow::Context;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncWriteExt;
use uhttp::Request;
use uhttp::Response;

use super::HandlerContext;
use super::internal::Delta;
use super::internal::Summary;
use super::internal::access_token;
use super::internal::match_alias;
use super::internal::split_lora;
use crate::platform::sail;

const POLL_INTERVAL: Duration = Duration::from_secs(2);

pub async fn v1_chat_completions_post(
  mut req: Request,
  res: Response,
  ctx: HandlerContext,
) -> uhttp::HandlerResult {
  let mut summary = Summary::new(
    req
      .headers
      .get("x-request-id")
      .and_then(|v| v.to_str().ok()),
    ctx.gap_threshold,
  );
  let bytes = match uhttp::body::bytes(&mut req.body).await {
    Ok(bytes) => bytes,
    Err(error) => {
      return error_response(
        res,
        &mut summary,
        400,
        "invalid_request_error",
        &error.into(),
      );
    }
  };
  summary.in_bytes = bytes.len();
  let body = match serde_json::from_slice::<serde_json::Value>(&bytes) {
    Ok(body) => body,
    Err(error) => {
      return error_response(
        res,
        &mut summary,
        400,
        "invalid_request_error",
        &error.into(),
      );
    }
  };
  if let Some(model) = body["model"].as_str() {
    summary.model(model);
  }
  let access_token = match access_token(&req) {
    Ok(token) => token,
    Err(error) => {
      return error_response(res, &mut summary, 401, "invalid_request_error", &error);
    }
  };

  summary.stream = body
    .get("stream")
    .and_then(|v| v.as_bool())
    .unwrap_or(false);
  if summary.stream {
    handle_stream(req, res, ctx, body, &access_token, summary).await
  } else {
    handle_blocking(req, res, ctx, body, &access_token, summary).await
  }
}

async fn handle_blocking(
  _req: Request,
  res: Response,
  ctx: HandlerContext,
  body: serde_json::Value,
  access_token: &str,
  mut summary: Summary,
) -> uhttp::HandlerResult {
  let (alias, lora) = match body["model"]
    .as_str()
    .context("missing model")
    .and_then(split_lora)
  {
    Ok(model) => model,
    Err(error) => return error_response(res, &mut summary, 400, "invalid_request_error", &error),
  };
  summary.model(alias);
  summary.tier = completion_window(alias);

  let request = match to_sail_request(&body, alias) {
    Ok(request) => request,
    Err(error) => return error_response(res, &mut summary, 400, "invalid_request_error", &error),
  };

  let idempotency_key = uuid::Uuid::new_v4().to_string();
  let pending = match sail::create_background_response(
    &ctx.client,
    &ctx.sail_api_base,
    access_token,
    &idempotency_key,
    completion_window(alias),
    lora,
    &request,
  )
  .await
  {
    Ok(pending) => pending,
    Err(error) => return error_response(res, &mut summary, 502, "server_error", &error),
  };
  summary.headers();
  summary.created(&pending);

  let response = match wait_for_completion(&ctx, access_token, pending, &mut summary).await {
    Ok(response) => response,
    Err(error) => return error_response(res, &mut summary, 502, "server_error", &error),
  };

  summary.response(&response);
  let completion = match to_completion(&response) {
    Ok(completion) => completion,
    Err(error) => {
      summary.status = Some(502);
      return res.status(502).json(json!({ "error": error }));
    }
  };
  summary.finish(completion.finish_reason);
  summary.status = Some(200);
  summary.done();

  let mut message = serde_json::Map::new();
  message.insert("role".to_string(), json!("assistant"));
  for delta in completion.deltas {
    if let Value::Object(fields) = delta {
      message.extend(fields);
    }
  }

  let response = json!({
    "id": response.id,
    "object": "chat.completion",
    "created": response.created_at,
    "model": response.model,
    "choices": [{
      "index": 0,
      "message": Value::Object(message),
      "finish_reason": completion.finish_reason
    }],
    "usage": to_chat_usage(&response.usage.unwrap_or_default())
  });

  res
    .header(uhttp::headers::CONTENT_TYPE, "application/json")
    .json(response)
}

async fn handle_stream(
  _req: Request,
  res: Response,
  ctx: HandlerContext,
  body: serde_json::Value,
  access_token: &str,
  mut summary: Summary,
) -> uhttp::HandlerResult {
  let (alias, lora) = match body["model"]
    .as_str()
    .context("missing model")
    .and_then(split_lora)
  {
    Ok(model) => model,
    Err(error) => return error_response(res, &mut summary, 400, "invalid_request_error", &error),
  };
  summary.model(alias);
  summary.tier = completion_window(alias);

  let request = match to_sail_request(&body, alias) {
    Ok(request) => request,
    Err(error) => return error_response(res, &mut summary, 400, "invalid_request_error", &error),
  };

  let idempotency_key = uuid::Uuid::new_v4().to_string();
  let include_usage = body["stream_options"]["include_usage"].as_bool() == Some(true);
  let window = completion_window(alias);
  if window == Some(sail::CompletionWindow::Asap) {
    let mut events = match sail::create_streaming_response(
      &ctx.client,
      &ctx.sail_api_base,
      access_token,
      &idempotency_key,
      window,
      lora,
      &request,
    )
    .await
    {
      Ok(events) => events,
      Err(error) => return error_response(res, &mut summary, 502, "server_error", &error),
    };
    summary.headers();
    return match next_created(&mut events, &mut summary).await {
      Ok(created) => {
        summary.created(&created);
        forward_stream(res, created, events, include_usage, summary)
      }
      Err(error) => error_response(res, &mut summary, 502, "server_error", &error),
    };
  }

  let pending = match sail::create_background_response(
    &ctx.client,
    &ctx.sail_api_base,
    access_token,
    &idempotency_key,
    window,
    lora,
    &request,
  )
  .await
  {
    Ok(pending) => pending,
    Err(error) => return error_response(res, &mut summary, 502, "server_error", &error),
  };

  summary.headers();
  summary.created(&pending);
  summary.status = Some(200);
  let created = pending.created_at;
  let id = pending.id.clone();
  let model = pending.model.clone();
  let access_token = access_token.to_string();
  let (response_body, mut stream) = uhttp::ResponseBody::chunked(64);

  tokio::spawn(async move {
    let chunk = |delta: serde_json::Value, finish_reason: Option<&str>| {
      json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{ "index": 0, "delta": delta, "finish_reason": finish_reason }]
      })
    };

    // Opening chunk, sent immediately
    let first = chunk(json!({ "role": "assistant", "content": "" }), None);
    if stream
      .write_all(format!("data: {first}\n\n").as_bytes())
      .await
      .is_err()
    {
      return;
    }

    let result = {
      let job = wait_for_completion(&ctx, &access_token, pending, &mut summary);
      tokio::pin!(job);

      let mut heartbeat = tokio::time::interval(Duration::from_secs(15));
      heartbeat.tick().await; // first tick is immediate

      loop {
        tokio::select! {
          result = &mut job => break result,
          _ = heartbeat.tick() => {
            if stream.write_all(b": keep-alive\n\n").await.is_err() {
              return; // client gone; returning drops `job`, cancelling it
            }
          }
        }
      }
    };

    let completion = match result {
      Ok(response) => {
        summary.response(&response);
        to_completion(&response).map(|completion| (response, completion))
      }
      Err(error) => {
        summary.upstream_error_from(&error);
        Err(json!({ "message": format!("{error:#}"), "type": "server_error" }))
      }
    };

    let mut frames = Vec::new();
    match completion {
      Ok((response, completion)) => {
        frames.extend(
          completion
            .deltas
            .into_iter()
            .map(|delta| chunk(delta, None)),
        );
        summary.finish(completion.finish_reason);
        frames.push(chunk(json!({}), Some(completion.finish_reason)));

        if include_usage {
          frames.push(json!({
            "id": id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [],
            "usage": to_chat_usage(&response.usage.unwrap_or_default()),
          }));
        }
      }
      Err(error) => frames.push(json!({ "error": error })),
    }

    for frame in frames {
      if stream
        .write_all(format!("data: {frame}\n\n").as_bytes())
        .await
        .is_err()
      {
        return;
      }
    }

    summary.done();
    let _ = stream.write_all(b"data: [DONE]\n\n").await;
    let _ = stream.shutdown().await;
  });

  res
    .header(uhttp::headers::CONTENT_TYPE, "text/event-stream")
    .header(uhttp::headers::CACHE_CONTROL, "no-cache")
    .header("x-accel-buffering", "no")
    .body(response_body)
}

fn forward_stream(
  res: Response,
  created: sail::SailResponse,
  mut events: sail::ResponseStream,
  include_usage: bool,
  mut summary: Summary,
) -> uhttp::HandlerResult {
  let (response_body, mut stream) = uhttp::ResponseBody::chunked(64);
  summary.status = Some(200);

  tokio::spawn(async move {
    let chunk = |delta: serde_json::Value, finish_reason: Option<&str>| {
      json!({
        "id": created.id,
        "object": "chat.completion.chunk",
        "created": created.created_at,
        "model": created.model,
        "choices": [{ "index": 0, "delta": delta, "finish_reason": finish_reason }]
      })
    };

    let mut frames = vec![chunk(json!({ "role": "assistant", "content": "" }), None)];
    // Chat tool call indexes are positions in this list of Sail output indexes.
    let mut tool_calls = Vec::new();
    loop {
      for frame in frames.drain(..) {
        if stream
          .write_all(format!("data: {frame}\n\n").as_bytes())
          .await
          .is_err()
        {
          return;
        }
      }

      let event = match events.next().await {
        Ok(Some(event)) => event,
        Ok(None) => {
          summary.upstream_error("stream_ended_early");
          frames.push(
            json!({ "error": { "message": "Sail stream ended early", "type": "server_error" } }),
          );
          break;
        }
        Err(error) => {
          summary.upstream_error_from(&error);
          frames
            .push(json!({ "error": { "message": format!("{error:#}"), "type": "server_error" } }));
          break;
        }
      };

      match event {
        sail::StreamEvent::OutputTextDelta { delta } => {
          summary.delta(Delta::Text);
          frames.push(chunk(json!({ "content": delta }), None))
        }
        sail::StreamEvent::RefusalDelta { delta } => {
          summary.delta(Delta::Text);
          frames.push(chunk(json!({ "refusal": delta }), None))
        }
        sail::StreamEvent::ReasoningDelta { delta } => {
          summary.delta(Delta::Reasoning);
          frames.push(chunk(json!({ "reasoning_content": delta }), None))
        }
        sail::StreamEvent::OutputItemAdded {
          output_index,
          item:
            sail::OutputItem::FunctionCall {
              call_id,
              name,
              arguments,
            },
        } => {
          summary.delta(Delta::ToolCall);
          frames.push(chunk(
            json!({ "tool_calls": [{
              "index": tool_calls.len(),
              "id": call_id,
              "type": "function",
              "function": { "name": name, "arguments": arguments },
            }] }),
            None,
          ));
          tool_calls.push(output_index);
        }
        sail::StreamEvent::FunctionCallArgumentsDelta {
          output_index,
          delta,
        } => {
          if let Some(index) = tool_calls.iter().position(|i| *i == output_index) {
            summary.delta(Delta::ToolCall);
            frames.push(chunk(
              json!({ "tool_calls": [{ "index": index, "function": { "arguments": delta } }] }),
              None,
            ));
          }
        }
        sail::StreamEvent::Finished { response } => {
          summary.response(&response);
          match to_completion(&response) {
            Ok(completion) => {
              let finish_reason = match completion.finish_reason {
                "stop" if !tool_calls.is_empty() => "tool_calls",
                reason => reason,
              };
              summary.finish(finish_reason);
              frames.push(chunk(json!({}), Some(finish_reason)));
              if include_usage {
                frames.push(json!({
                  "id": created.id,
                  "object": "chat.completion.chunk",
                  "created": created.created_at,
                  "model": created.model,
                  "choices": [],
                  "usage": to_chat_usage(&response.usage.unwrap_or_default()),
                }));
              }
            }
            Err(error) => frames.push(json!({ "error": error })),
          }
          break;
        }
        sail::StreamEvent::Error {
          message,
          code,
          param,
        } => {
          summary.upstream_error(stream_error_code(&code));
          frames.push(json!({ "error": {
            "message": message,
            "type": "server_error",
            "param": param,
            "code": code,
          } }));
          break;
        }
        _ => {}
      }
    }

    for frame in frames {
      if stream
        .write_all(format!("data: {frame}\n\n").as_bytes())
        .await
        .is_err()
      {
        return;
      }
    }

    summary.done();
    let _ = stream.write_all(b"data: [DONE]\n\n").await;
    let _ = stream.shutdown().await;
  });

  res
    .header(uhttp::headers::CONTENT_TYPE, "text/event-stream")
    .header(uhttp::headers::CACHE_CONTROL, "no-cache")
    .header("x-accel-buffering", "no")
    .body(response_body)
}

fn error_response(
  res: Response,
  summary: &mut Summary,
  status: u16,
  kind: &str,
  error: &anyhow::Error,
) -> uhttp::HandlerResult {
  summary.status = Some(status);
  if status >= 500 {
    summary.upstream_error_from(error);
  } else {
    summary.client_error(kind);
  }
  res
    .status(status)
    .json(json!({ "error": { "message": format!("{error:#}"), "type": kind } }))
}

async fn next_created(
  events: &mut sail::ResponseStream,
  summary: &mut Summary,
) -> anyhow::Result<sail::SailResponse> {
  loop {
    match events.next().await? {
      Some(sail::StreamEvent::Created { response }) => return Ok(response),
      Some(sail::StreamEvent::Finished { response }) => {
        summary.response(&response);
        anyhow::bail!(
          "Sail response {:?} before response.created",
          response.status
        )
      }
      Some(sail::StreamEvent::Error { message, code, .. }) => {
        summary.upstream_error(stream_error_code(&code));
        anyhow::bail!("Stream failed: {}", message.unwrap_or_default())
      }
      Some(_) => {}
      None => anyhow::bail!("Stream ended before response.created"),
    }
  }
}

fn stream_error_code(code: &Option<Value>) -> &str {
  code
    .as_ref()
    .and_then(Value::as_str)
    .unwrap_or("stream_error")
}

async fn wait_for_completion(
  ctx: &HandlerContext,
  access_token: &str,
  mut response: sail::SailResponse,
  summary: &mut Summary,
) -> anyhow::Result<sail::SailResponse> {
  while !response.status.is_terminal() {
    summary.poll(response.status);
    tokio::time::sleep(POLL_INTERVAL).await;
    if let Some(next) =
      sail::get_response(&ctx.client, &ctx.sail_api_base, access_token, &response.id).await?
    {
      response = next;
    }
  }
  Ok(response)
}

fn completion_window(alias: &str) -> Option<sail::CompletionWindow> {
  match alias {
    "deepseek-flash" | "glm-latest" => Some(sail::CompletionWindow::Asap),
    "deepseek-flash-flex" | "glm-latest-flex" => Some(sail::CompletionWindow::Flex),
    "deepseek-flash-balanced" | "glm-latest-balanced" => Some(sail::CompletionWindow::Balanced),
    _ => None,
  }
}

fn to_sail_request(
  body: &Value,
  alias: &str,
) -> anyhow::Result<sail::CreateResponseRequest> {
  let mut input = Vec::new();
  for message in body["messages"].as_array().context("missing messages")? {
    push_input_items(&mut input, message)?;
  }

  let tools = body["tools"]
    .as_array()
    .into_iter()
    .flatten()
    .map(to_sail_tool)
    .collect::<anyhow::Result<Vec<_>>>()?;

  let tool_choice = match &body["tool_choice"] {
    Value::Null => None,
    Value::String(_) => Some(sail::ToolChoice::Mode(
      serde_json::from_value(body["tool_choice"].clone()).context("invalid tool_choice")?,
    )),
    choice => Some(sail::ToolChoice::Function(sail::FunctionToolChoice {
      name: required_str(&choice["function"]["name"], "tool_choice.function.name")?,
    })),
  };

  let text = match body["response_format"]["type"].as_str() {
    None => None,
    Some("text") => Some(sail::TextConfig {
      format: sail::TextFormat::Text,
    }),
    Some("json_schema") => {
      let schema = &body["response_format"]["json_schema"];
      Some(sail::TextConfig {
        format: sail::TextFormat::JsonSchema {
          name: required_str(&schema["name"], "response_format.json_schema.name")?,
          description: schema["description"].as_str().map(str::to_string),
          schema: non_null(&schema["schema"]),
          strict: schema["strict"].as_bool(),
        },
      })
    }
    Some(other) => anyhow::bail!("unsupported response_format: {other}"),
  };

  let reasoning = non_null(&body["reasoning_effort"])
    .map(serde_json::from_value)
    .transpose()
    .context("invalid reasoning_effort")?
    .map(|effort| sail::ReasoningConfig {
      effort: Some(effort),
      generate_summary: Some(sail::ReasoningSummary::Auto),
    });

  let glm = matches!(
    alias,
    "glm-latest" | "glm-latest-balanced" | "glm-latest-flex"
  );
  let deepseek = matches!(
    alias,
    "deepseek-flash" | "deepseek-flash-balanced" | "deepseek-flash-flex"
  );

  Ok(sail::CreateResponseRequest {
    model: match_alias(alias).to_string(),
    input,
    instructions: None,
    tools,
    tool_choice,
    parallel_tool_calls: body["parallel_tool_calls"].as_bool(),
    max_output_tokens: body["max_completion_tokens"]
      .as_u64()
      .or(body["max_tokens"].as_u64())
      .or(glm.then_some(32000)),
    temperature: body["temperature"]
      .as_f64()
      .or((glm || deepseek).then_some(1.0)),
    top_p: body["top_p"]
      .as_f64()
      .or(glm.then_some(0.95))
      .or(deepseek.then_some(1.0)),
    text,
    reasoning,
    user: body["user"].as_str().map(str::to_string),
  })
}

fn push_input_items(
  input: &mut Vec<sail::InputItem>,
  message: &Value,
) -> anyhow::Result<()> {
  let content = &message["content"];
  match message["role"].as_str() {
    Some("system" | "developer") => input.push(text_message(sail::Role::System, content)),
    Some("user") => input.push(sail::InputItem::Message(sail::InputMessage {
      role: sail::Role::User,
      content: to_user_content(content)?,
    })),
    Some("assistant") => {
      if !content_text(content).is_empty() {
        input.push(text_message(sail::Role::Assistant, content));
      }
      for call in message["tool_calls"].as_array().into_iter().flatten() {
        input.push(sail::InputItem::FunctionCall(sail::FunctionCall {
          call_id: required_str(&call["id"], "tool_calls[].id")?,
          name: required_str(&call["function"]["name"], "tool_calls[].function.name")?,
          arguments: call["function"]["arguments"]
            .as_str()
            .unwrap_or("{}")
            .to_string(),
        }));
      }
    }
    Some("tool") => input.push(sail::InputItem::FunctionCallOutput(
      sail::FunctionCallOutput {
        call_id: required_str(&message["tool_call_id"], "tool_call_id")?,
        output: content_text(content),
      },
    )),
    role => anyhow::bail!("unsupported message role: {role:?}"),
  }
  Ok(())
}

fn text_message(
  role: sail::Role,
  content: &Value,
) -> sail::InputItem {
  sail::InputItem::Message(sail::InputMessage {
    role,
    content: sail::MessageContent::Text(content_text(content)),
  })
}

fn content_text(content: &Value) -> String {
  match content {
    Value::String(text) => text.clone(),
    Value::Array(parts) => parts
      .iter()
      .filter_map(|part| part["text"].as_str())
      .collect(),
    _ => String::new(),
  }
}

fn to_user_content(content: &Value) -> anyhow::Result<sail::MessageContent> {
  let Value::Array(parts) = content else {
    return Ok(sail::MessageContent::Text(content_text(content)));
  };

  let parts = parts
    .iter()
    .map(|part| match part["type"].as_str() {
      Some("text") => Ok(sail::InputContent::Text {
        text: required_str(&part["text"], "content[].text")?,
      }),
      Some("image_url") => Ok(sail::InputContent::Image {
        image_url: required_str(&part["image_url"]["url"], "content[].image_url.url")?,
        detail: non_null(&part["image_url"]["detail"])
          .map(serde_json::from_value)
          .transpose()
          .context("invalid content[].image_url.detail")?,
      }),
      Some("file") => Ok(sail::InputContent::File {
        file_data: required_str(&part["file"]["file_data"], "content[].file.file_data")?,
        filename: part["file"]["filename"].as_str().map(str::to_string),
      }),
      kind => anyhow::bail!("unsupported content part: {kind:?}"),
    })
    .collect::<anyhow::Result<Vec<_>>>()?;

  Ok(sail::MessageContent::Parts(parts))
}

fn to_sail_tool(tool: &Value) -> anyhow::Result<sail::FunctionTool> {
  if tool["type"] != "function" {
    anyhow::bail!("unsupported tool type: {}", tool["type"]);
  }
  let function = &tool["function"];
  Ok(sail::FunctionTool {
    name: required_str(&function["name"], "tools[].function.name")?,
    description: function["description"].as_str().map(str::to_string),
    parameters: non_null(&function["parameters"]),
    strict: function["strict"].as_bool(),
  })
}

fn required_str(
  value: &Value,
  field: &str,
) -> anyhow::Result<String> {
  value
    .as_str()
    .map(str::to_string)
    .with_context(|| format!("missing {field}"))
}

fn non_null(value: &Value) -> Option<Value> {
  (!value.is_null()).then(|| value.clone())
}

struct Completion {
  deltas: Vec<Value>,
  finish_reason: &'static str,
}

fn to_completion(response: &sail::SailResponse) -> Result<Completion, Value> {
  if matches!(
    response.status,
    sail::ResponseStatus::Failed | sail::ResponseStatus::Cancelled
  ) {
    let error = response.error.as_ref();
    return Err(json!({
      "message": error
        .and_then(|error| error.message.clone())
        .unwrap_or_else(|| format!("Sail response {:?}", response.status)),
      "type": error
        .and_then(|error| error.kind.clone())
        .unwrap_or_else(|| "server_error".to_string()),
      "param": error.and_then(|error| error.param.clone()),
      "code": error.and_then(|error| error.code.clone()),
    }));
  }

  let mut reasoning = String::new();
  let mut content = String::new();
  let mut refusal = String::new();
  let mut tool_calls = Vec::new();

  for item in response.output.iter().flatten() {
    match item {
      sail::OutputItem::Message { content: parts } => {
        for part in parts {
          match part {
            sail::OutputContent::OutputText { text } => content.push_str(text),
            sail::OutputContent::Refusal { refusal: text } => refusal.push_str(text),
            sail::OutputContent::Unknown => {}
          }
        }
      }
      sail::OutputItem::FunctionCall {
        call_id,
        name,
        arguments,
      } => tool_calls.push(json!({
        "index": tool_calls.len(),
        "id": call_id,
        "type": "function",
        "function": { "name": name, "arguments": arguments },
      })),
      sail::OutputItem::Reasoning { summary, content } => {
        for part in summary.iter().chain(content.iter()).flatten() {
          match part {
            sail::ReasoningContent::SummaryText { text }
            | sail::ReasoningContent::ReasoningText { text } => reasoning.push_str(text),
            sail::ReasoningContent::Unknown => {}
          }
        }
      }
      sail::OutputItem::Unknown => {}
    }
  }

  let finish_reason = if response.status == sail::ResponseStatus::Incomplete {
    match response
      .incomplete_details
      .as_ref()
      .and_then(|details| details.reason)
    {
      Some(sail::IncompleteReason::ContentFilter) => "content_filter",
      _ => "length",
    }
  } else if tool_calls.is_empty() {
    "stop"
  } else {
    "tool_calls"
  };

  let mut deltas = Vec::new();
  if !reasoning.is_empty() {
    deltas.push(json!({ "reasoning_content": reasoning }));
  }
  if !content.is_empty() {
    deltas.push(json!({ "content": content }));
  }
  if !refusal.is_empty() {
    deltas.push(json!({ "refusal": refusal }));
  }
  if !tool_calls.is_empty() {
    deltas.push(json!({ "tool_calls": tool_calls }));
  }

  Ok(Completion {
    deltas,
    finish_reason,
  })
}

fn to_chat_usage(usage: &sail::Usage) -> Value {
  json!({
    "prompt_tokens": usage.input_tokens,
    "completion_tokens": usage.output_tokens,
    "total_tokens": usage.total_tokens,
    "prompt_tokens_details": { "cached_tokens": usage.input_tokens_details.cached_tokens },
    "completion_tokens_details": { "reasoning_tokens": usage.output_tokens_details.reasoning_tokens },
  })
}

#[cfg(test)]
mod tests {
  use std::sync::Arc;
  use std::sync::Mutex;
  use std::sync::atomic::AtomicUsize;
  use std::sync::atomic::Ordering;
  use std::time::Duration;

  use serde_json::json;
  use tokio::io::AsyncReadExt;
  use tokio::io::AsyncWriteExt;
  use tokio::net::TcpListener;
  use uhttp::Request;
  use uhttp::Response;

  use super::super::HandlerContext;
  use super::v1_chat_completions_post;

  #[derive(Clone, Default)]
  struct Logs(Arc<Mutex<Vec<u8>>>);

  impl std::io::Write for Logs {
    fn write(
      &mut self,
      buf: &[u8],
    ) -> std::io::Result<usize> {
      self.0.lock().unwrap().extend_from_slice(buf);
      Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
      Ok(())
    }
  }

  // Streams deltas until the proxy drops the connection.
  async fn fake_sail() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
      let (mut socket, _) = listener.accept().await.unwrap();
      let mut request = Vec::new();
      while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        let mut buf = [0; 4096];
        let n = socket.read(&mut buf).await.unwrap();
        request.extend_from_slice(&buf[..n]);
      }
      let created = json!({ "type": "response.created", "response": {
        "id": "resp_t", "created_at": 0, "status": "in_progress", "model": "m"
      } });
      let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\ndata: {created}\n\n"
      );
      socket.write_all(head.as_bytes()).await.unwrap();
      let delta = json!({ "type": "response.output_text.delta", "delta": "hi" });
      while socket
        .write_all(format!("data: {delta}\n\n").as_bytes())
        .await
        .is_ok()
      {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }
    });
    format!("http://{addr}")
  }

  fn queued() -> serde_json::Value {
    json!({ "id": "resp_f", "created_at": 0, "status": "queued", "model": "m" })
  }

  // Answers the create and every poll with `queued`, counting polls.
  async fn fake_background_sail(polls: Arc<AtomicUsize>) -> (String, uhttp::ServerHandle) {
    let mut app = uhttp::Router::<Arc<AtomicUsize>>::new(polls);
    app.post(
      "/responses",
      async |_req: Request, res: Response, _polls: Arc<AtomicUsize>| res.status(202).json(queued()),
    );
    app.get(
      "/responses/:id",
      async |_req: Request, res: Response, polls: Arc<AtomicUsize>| {
        polls.fetch_add(1, Ordering::SeqCst);
        res.json(queued())
      },
    );
    let server = uhttp::Server::builder()
      .handler(app.handler())
      .bind("127.0.0.1:0")
      .await
      .unwrap()
      .spawn();
    (format!("http://{}", server.local_addr()), server)
  }

  fn capture_logs() -> (Logs, tracing::subscriber::DefaultGuard) {
    let logs = Logs::default();
    let writer = logs.clone();
    let guard = tracing::subscriber::set_default(
      tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .finish(),
    );
    (logs, guard)
  }

  async fn proxy(sail_api_base: String) -> uhttp::ServerHandle {
    let ctx = HandlerContext {
      sail_api_base,
      client: reqwest::Client::new(),
      gap_threshold: Duration::from_secs(5),
    };
    let mut app = uhttp::Router::<HandlerContext>::new(ctx);
    app.post("/v1/chat/completions", v1_chat_completions_post);
    uhttp::Server::builder()
      .handler(app.handler())
      .bind("127.0.0.1:0")
      .await
      .unwrap()
      .spawn()
  }

  async fn post_stream(
    server: &uhttp::ServerHandle,
    model: &str,
  ) -> reqwest::Response {
    post(server, model, true).await
  }

  async fn post(
    server: &uhttp::ServerHandle,
    model: &str,
    stream: bool,
  ) -> reqwest::Response {
    reqwest::Client::new()
      .post(format!(
        "http://{}/v1/chat/completions",
        server.local_addr()
      ))
      .bearer_auth("k")
      .json(&json!({
        "model": model,
        "stream": stream,
        "messages": [{ "role": "user", "content": "x" }]
      }))
      .send()
      .await
      .unwrap()
  }

  // Wall-clock deadline: paused tests fast-forward Tokio time while sockets are idle.
  async fn summary_line(logs: &Logs) -> String {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
      let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
      if let Some(line) = text.lines().find(|line| line.contains(" outcome=")) {
        return line.to_string();
      }
      assert!(std::time::Instant::now() < deadline, "no summary line");
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
  }

  #[tokio::test]
  async fn client_disconnect_mid_stream_is_logged() {
    let (logs, _guard) = capture_logs();
    let server = proxy(fake_sail().await).await;

    let mut res = post_stream(&server, "deepseek-flash").await;
    while !String::from_utf8_lossy(&res.chunk().await.unwrap().unwrap()).contains("\"hi\"") {}
    drop(res);

    let line = summary_line(&logs).await;
    assert!(line.contains(" sail_id=resp_t "), "{line}");
    assert!(line.contains(" upstream_headers="), "{line}");
    assert!(line.contains(" first_text="), "{line}");
    assert!(
      line.ends_with(" outcome=client_disconnect status=200 upstream=dropped_stream"),
      "{line}"
    );
    server.shutdown();
  }

  // Paused time auto-advances through the 2 s polls and 15 s heartbeats.
  #[tokio::test(start_paused = true)]
  async fn client_disconnect_from_flex_abandons_background_response() {
    let (logs, _guard) = capture_logs();
    let polls = Arc::new(AtomicUsize::new(0));
    let (sail_api_base, sail) = fake_background_sail(polls.clone()).await;
    let server = proxy(sail_api_base).await;

    let mut res = post_stream(&server, "deepseek-flash-flex").await;
    res.chunk().await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    drop(res);

    let line = summary_line(&logs).await;
    assert!(line.contains(" sail_id=resp_f "), "{line}");
    assert!(line.contains(" tier=flex "), "{line}");
    assert!(line.contains(" upstream_headers="), "{line}");
    assert!(line.contains(" queued="), "{line}");
    assert!(!line.contains(" completed="), "{line}");
    assert!(
      line.ends_with(" outcome=client_disconnect status=200 upstream=abandoned_background"),
      "{line}"
    );

    let after_disconnect = polls.load(Ordering::SeqCst);
    assert!(after_disconnect > 0);
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(polls.load(Ordering::SeqCst), after_disconnect);
    server.shutdown();
    sail.shutdown();
  }

  #[tokio::test]
  async fn client_disconnect_from_blocking_flex_abandons_background_response() {
    let (logs, _guard) = capture_logs();
    let polls = Arc::new(AtomicUsize::new(0));
    let (sail_api_base, sail) = fake_background_sail(polls.clone()).await;
    let server = proxy(sail_api_base).await;

    let request = post(&server, "deepseek-flash-flex", false);
    assert!(
      tokio::time::timeout(Duration::from_millis(200), request)
        .await
        .is_err()
    );

    let line = summary_line(&logs).await;
    assert!(line.contains(" sail_id=resp_f "), "{line}");
    assert!(line.contains(" stream=false "), "{line}");
    assert!(
      line.ends_with(" outcome=client_disconnect upstream=abandoned_background"),
      "{line}"
    );
    server.shutdown();
    sail.shutdown();
  }
}
