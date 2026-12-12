pub fn match_alias(input: &str) -> &str {
  match input {
    "deepseek-flash" | "deepseek-flash-balanced" => "deepseek-ai/DeepSeek-V4.1-Flash-1017",
    "deepseek-flash-flex" => "deepseek-ai/DeepSeek-V4.1-Flash-1017",
    "glm-latest" | "glm-latest-balanced" | "glm-latest-flex" => "zai-org/GLM-5.3",
    v => v,
  }
}
