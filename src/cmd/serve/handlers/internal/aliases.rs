pub fn match_alias(input: &str) -> &str {
  match input {
    "deepseek-flash" | "deepseek-flash-balanced" => "deepseek-ai/DeepSeek-V4.1-Flash-1017",
    "deepseek-flash-flex" => "deepseek-ai/DeepSeek-V4.1-Flash-1017",
    "glm-latest" | "glm-latest-balanced" | "glm-latest-flex" => "zai-org/GLM-5.3",
    v => v,
  }
}

pub fn split_lora(input: &str) -> anyhow::Result<(&str, Option<&str>)> {
  match input.split_once('+') {
    None => Ok((input, None)),
    Some((_, lora)) if lora.contains('+') => anyhow::bail!("only one LoRA is supported"),
    Some((alias, lora)) => Ok((alias, Some(lora))),
  }
}
