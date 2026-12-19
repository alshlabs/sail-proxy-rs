use std::fmt;
use std::time::Duration;

use tokio::time::Instant;

use crate::platform::sail;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delta {
  Reasoning,
  Text,
  ToolCall,
}

/// One per request; logs a `key=value` summary line when dropped.
pub struct Summary {
  start: Instant,
  gap_threshold: Duration,
  req: String,
  client_req: Option<String>,
  model: Option<String>,
  pub tier: Option<sail::CompletionWindow>,
  pub stream: bool,
  pub in_bytes: usize,
  sail_id: Option<String>,
  upstream_headers: Option<Duration>,
  created: Option<Duration>,
  first_reasoning: Option<Duration>,
  first_text: Option<Duration>,
  first_tool_call: Option<Duration>,
  last_delta: Option<Duration>,
  max_gap: Option<Duration>,
  gaps_over: u64,
  usage: Option<sail::Usage>,
  polls: Option<u64>,
  queued: Option<Duration>,
  in_progress: Option<Duration>,
  completed: Option<Duration>,
  finish: Option<&'static str>,
  done: bool,
  failure: Option<(&'static str, String)>,
  pub status: Option<u16>,
  upstream_status: Option<u16>,
}

impl Summary {
  pub fn new(
    client_req: Option<&str>,
    gap_threshold: Duration,
  ) -> Self {
    Self {
      start: Instant::now(),
      gap_threshold,
      req: uuid::Uuid::new_v4().simple().to_string(),
      client_req: client_req.and_then(token),
      model: None,
      tier: None,
      stream: false,
      in_bytes: 0,
      sail_id: None,
      upstream_headers: None,
      created: None,
      first_reasoning: None,
      first_text: None,
      first_tool_call: None,
      last_delta: None,
      max_gap: None,
      gaps_over: 0,
      usage: None,
      polls: None,
      queued: None,
      in_progress: None,
      completed: None,
      finish: None,
      done: false,
      failure: None,
      status: None,
      upstream_status: None,
    }
  }

  pub fn model(
    &mut self,
    alias: &str,
  ) {
    self.model = token(alias);
  }

  pub fn headers(&mut self) {
    self.upstream_headers.get_or_insert(self.start.elapsed());
  }

  pub fn created(
    &mut self,
    response: &sail::SailResponse,
  ) {
    self.sail_id.get_or_insert_with(|| response.id.clone());
    self.created.get_or_insert(self.start.elapsed());
  }

  pub fn delta(
    &mut self,
    kind: Delta,
  ) {
    let now = self.start.elapsed();
    let first = match kind {
      Delta::Reasoning => &mut self.first_reasoning,
      Delta::Text => &mut self.first_text,
      Delta::ToolCall => &mut self.first_tool_call,
    };
    first.get_or_insert(now);

    if let Some(last) = self.last_delta.replace(now) {
      let gap = now.saturating_sub(last);
      if gap > self.gap_threshold {
        self.gaps_over = self.gaps_over.saturating_add(1);
      }
      if self.max_gap.is_none_or(|max| gap > max) {
        self.max_gap = Some(gap);
      }
    }
  }

  pub fn poll(
    &mut self,
    status: sail::ResponseStatus,
  ) {
    self.polls = Some(self.polls.unwrap_or(0).saturating_add(1));
    match status {
      sail::ResponseStatus::Queued => self.queued.get_or_insert(self.start.elapsed()),
      sail::ResponseStatus::InProgress => self.in_progress.get_or_insert(self.start.elapsed()),
      _ => return,
    };
  }

  /// Records the final Sail response: usage, and the failure if it failed.
  pub fn response(
    &mut self,
    response: &sail::SailResponse,
  ) {
    self.sail_id.get_or_insert_with(|| response.id.clone());
    self.completed.get_or_insert(self.start.elapsed());
    self.usage = response.usage.clone();
    let fallback = match response.status {
      sail::ResponseStatus::Failed => "failed",
      sail::ResponseStatus::Cancelled => "cancelled",
      _ => return,
    };
    let error = response.error.as_ref();
    let class = error
      .and_then(|error| match &error.code {
        Some(serde_json::Value::String(code)) => token(code),
        Some(code) => token(&code.to_string()),
        None => None,
      })
      .or_else(|| error.and_then(|error| error.kind.as_deref().and_then(token)));
    self.upstream_error(class.as_deref().unwrap_or(fallback));
  }

  pub fn finish(
    &mut self,
    reason: &'static str,
  ) {
    self.finish = Some(reason);
  }

  /// Marks the response as fully handed to the client.
  pub fn done(&mut self) {
    self.done = true;
  }

  pub fn client_error(
    &mut self,
    error: &str,
  ) {
    self.fail("client_error", error);
  }

  pub fn proxy_error(
    &mut self,
    error: &str,
  ) {
    self.fail("proxy_error", error);
  }

  pub fn upstream_error(
    &mut self,
    error: &str,
  ) {
    self.fail("upstream_error", error);
  }

  /// Keeps the first failure, which is the most specific.
  fn fail(
    &mut self,
    outcome: &'static str,
    error: &str,
  ) {
    self.failure.get_or_insert_with(|| {
      (
        outcome,
        token(error).unwrap_or_else(|| "invalid".to_string()),
      )
    });
  }

  pub fn upstream_error_from(
    &mut self,
    error: &anyhow::Error,
  ) {
    if self.failure.is_some() {
      return;
    }
    self.upstream_status = error
      .downcast_ref::<sail::HttpError>()
      .map(|error| error.status);
    let class = if self.upstream_status.is_some() {
      "http_status"
    } else if error.downcast_ref::<reqwest::Error>().is_some() {
      "transport"
    } else if error.downcast_ref::<serde_json::Error>().is_some() {
      "decode"
    } else {
      "upstream"
    };
    self.upstream_error(class);
  }

  fn gen_tps(&self) -> Option<f64> {
    let first = [self.first_reasoning, self.first_text, self.first_tool_call]
      .into_iter()
      .flatten()
      .min()?;
    let window = self.completed?.checked_sub(first)?.as_secs_f64();
    let out_tok = self.usage.as_ref()?.output_tokens;
    (window > 0.0).then(|| out_tok as f64 / window)
  }
}

impl fmt::Display for Summary {
  fn fmt(
    &self,
    f: &mut fmt::Formatter<'_>,
  ) -> fmt::Result {
    let total = self.start.elapsed();
    let outcome = match &self.failure {
      Some((outcome, _)) => outcome,
      None if self.done => "ok",
      None => "client_disconnect",
    };
    let tier = self.tier.map(|tier| match tier {
      sail::CompletionWindow::Asap => "asap",
      sail::CompletionWindow::Balanced => "balanced",
      sail::CompletionWindow::Flex => "flex",
    });

    write!(f, "req={}", self.req)?;
    field(f, "client_req", self.client_req.as_deref())?;
    field(f, "sail_id", self.sail_id.as_deref())?;
    field(f, "model", self.model.as_deref())?;
    field(f, "tier", tier)?;
    write!(f, " stream={} in_bytes={}", self.stream, self.in_bytes)?;
    field(f, "upstream_headers", self.upstream_headers.map(Secs))?;
    field(f, "created", self.created.map(Secs))?;
    field(f, "first_reasoning", self.first_reasoning.map(Secs))?;
    field(f, "first_text", self.first_text.map(Secs))?;
    field(f, "first_tool_call", self.first_tool_call.map(Secs))?;
    field(f, "completed", self.completed.map(Secs))?;
    write!(f, " total={}", Secs(total))?;
    if let Some(usage) = &self.usage {
      write!(
        f,
        " in_tok={} cached_tok={} out_tok={} reasoning_tok={}",
        usage.input_tokens,
        usage.input_tokens_details.cached_tokens,
        usage.output_tokens,
        usage.output_tokens_details.reasoning_tokens
      )?;
    }
    if let Some(tps) = self.gen_tps() {
      write!(f, " gen_tps={tps:.1}")?;
    }
    field(f, "max_gap", self.max_gap.map(Secs))?;
    if self.last_delta.is_some() {
      write!(f, " gaps_over_threshold={}", self.gaps_over)?;
    }
    field(f, "polls", self.polls)?;
    field(f, "queued", self.queued.map(Secs))?;
    field(f, "in_progress", self.in_progress.map(Secs))?;
    field(f, "finish", self.finish)?;
    write!(f, " outcome={outcome}")?;
    field(f, "status", self.status)?;
    field(f, "upstream_status", self.upstream_status)?;
    field(f, "error", self.failure.as_ref().map(|(_, error)| error))?;
    if outcome == "client_disconnect" {
      // Neither is a confirmed cancel: Sail may keep generating after a dropped stream, and does after an abandoned background poll.
      let upstream = match self.tier {
        Some(sail::CompletionWindow::Asap) => "dropped_stream",
        Some(sail::CompletionWindow::Balanced | sail::CompletionWindow::Flex) => {
          "abandoned_background"
        }
        None => "dropped_request",
      };
      write!(f, " upstream={upstream}")?;
    }
    Ok(())
  }
}

impl Drop for Summary {
  fn drop(&mut self) {
    tracing::info!(target: "summary", "{self}");
  }
}

struct Secs(Duration);

impl fmt::Display for Secs {
  fn fmt(
    &self,
    f: &mut fmt::Formatter<'_>,
  ) -> fmt::Result {
    write!(f, "{:.2}", self.0.as_secs_f64())
  }
}

fn field(
  f: &mut fmt::Formatter<'_>,
  name: &str,
  value: Option<impl fmt::Display>,
) -> fmt::Result {
  match value {
    Some(value) => write!(f, " {name}={value}"),
    None => Ok(()),
  }
}

// Client- and upstream-supplied values must not break the one-line `key=value` format.
fn token(value: &str) -> Option<String> {
  (!value.is_empty() && value.len() <= 128 && value.bytes().all(|b| b.is_ascii_graphic()))
    .then(|| value.to_string())
}

#[cfg(test)]
mod tests {
  use std::time::Duration;

  use serde_json::json;
  use tokio::time::advance;

  use super::Delta;
  use super::Summary;
  use crate::platform::sail;

  fn completed(output_tokens: u64) -> sail::SailResponse {
    serde_json::from_value(json!({
      "id": "resp_1",
      "created_at": 0,
      "status": "completed",
      "model": "m",
      "usage": {
        "input_tokens": 10,
        "input_tokens_details": { "cached_tokens": 4 },
        "output_tokens": output_tokens,
        "output_tokens_details": { "reasoning_tokens": 3 },
        "total_tokens": 10 + output_tokens
      }
    }))
    .unwrap()
  }

  #[tokio::test(start_paused = true)]
  async fn captures_first_deltas_and_gaps() {
    let mut summary = Summary::new(Some("abc-1"), Duration::from_secs(5));
    advance(Duration::from_secs(1)).await;
    summary.delta(Delta::Reasoning);
    advance(Duration::from_secs(2)).await;
    summary.delta(Delta::Text);
    summary.delta(Delta::Reasoning);
    advance(Duration::from_secs(6)).await;
    summary.delta(Delta::Text);
    advance(Duration::from_secs(1)).await;
    summary.delta(Delta::ToolCall);
    summary.done();

    let line = summary.to_string();
    assert!(line.contains(" client_req=abc-1 "), "{line}");
    assert!(
      line.contains(" first_reasoning=1.00 first_text=3.00 first_tool_call=10.00 total=10.00"),
      "{line}"
    );
    assert!(
      line.contains(" max_gap=6.00 gaps_over_threshold=1 "),
      "{line}"
    );
    assert!(line.contains(" outcome=ok"), "{line}");
    assert!(!line.contains("gen_tps"), "{line}");
  }

  #[tokio::test(start_paused = true)]
  async fn gen_tps_uses_window_from_first_delta() {
    let mut summary = Summary::new(None, Duration::from_secs(5));
    advance(Duration::from_secs(1)).await;
    summary.delta(Delta::Text);
    advance(Duration::from_secs(4)).await;
    summary.response(&completed(200));
    advance(Duration::from_secs(3)).await;

    let line = summary.to_string();
    assert!(line.contains(" completed=5.00 total=8.00 "), "{line}");
    assert!(
      line.contains(" in_tok=10 cached_tok=4 out_tok=200 reasoning_tok=3 gen_tps=50.0 "),
      "{line}"
    );
    assert!(!line.contains("max_gap"), "{line}");
  }

  #[tokio::test(start_paused = true)]
  async fn gen_tps_omitted_for_zero_window_or_missing_usage() {
    let mut summary = Summary::new(None, Duration::from_secs(5));
    summary.delta(Delta::Text);
    summary.response(&completed(200));
    assert!(!summary.to_string().contains("gen_tps"));

    let mut summary = Summary::new(None, Duration::from_secs(5));
    summary.delta(Delta::Text);
    advance(Duration::from_secs(1)).await;
    assert!(!summary.to_string().contains("gen_tps"));
  }

  #[tokio::test(start_paused = true)]
  async fn outcome_defaults_to_client_disconnect() {
    let mut summary = Summary::new(Some("has space"), Duration::from_secs(5));
    summary.tier = Some(sail::CompletionWindow::Flex);
    let line = summary.to_string();
    assert!(
      line.ends_with(" outcome=client_disconnect upstream=abandoned_background"),
      "{line}"
    );
    assert!(!line.contains("client_req"), "{line}");
  }

  #[tokio::test(start_paused = true)]
  async fn failure_values_cannot_break_the_line() {
    let mut summary = Summary::new(None, Duration::from_secs(5));
    summary.upstream_error("bad code\nx=1");
    summary.proxy_error("later");
    assert!(
      summary
        .to_string()
        .ends_with(" outcome=upstream_error error=invalid"),
      "{summary}"
    );
  }

  #[tokio::test(start_paused = true)]
  async fn failed_response_is_upstream_error() {
    let mut summary = Summary::new(None, Duration::from_secs(5));
    summary.response(
      &serde_json::from_value(json!({
        "id": "resp_2",
        "created_at": 0,
        "status": "failed",
        "model": "m",
        "error": { "message": "secret prompt text", "code": "server_error" }
      }))
      .unwrap(),
    );
    let line = summary.to_string();
    assert!(
      line.ends_with(" outcome=upstream_error error=server_error"),
      "{line}"
    );
    assert!(line.contains(" sail_id=resp_2 "), "{line}");
  }
}
