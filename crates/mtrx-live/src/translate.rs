//! Translation client — translates text between languages.
//!
//! Supports multiple backends:
//! - DeepL API (fast, optimized for real-time translation)
//! - OpenAI API (GPT-based, flexible)

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

/// Translation backend selection.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TranslateBackend {
    Deepl,
    Openai,
}

/// Translation configuration.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TranslateConfig {
    pub backend: TranslateBackend,
    /// API key for the selected backend.
    pub api_key: String,
    /// Target languages (ISO 639-1). e.g., ["en", "ja"]
    pub target_languages: Vec<String>,
    /// Source language hint (auto-detected if None).
    pub source_language: Option<String>,
    /// API endpoint override.
    pub api_url: Option<String>,
    /// OpenAI model (only for openai backend). Default: "gpt-4o-mini"
    #[serde(default = "default_translate_model")]
    pub model: String,
    /// Request timeout in seconds.
    #[serde(default = "default_translate_timeout")]
    pub timeout_secs: u64,
}

fn default_translate_model() -> String {
    "gpt-4o-mini".to_string()
}

fn default_translate_timeout() -> u64 {
    15
}

/// A translated text result.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Translation {
    /// Source text (original).
    pub source_text: String,
    /// Source language (detected or provided).
    pub source_language: String,
    /// Target language.
    pub target_language: String,
    /// Translated text.
    pub translated_text: String,
    /// Segment index from STT.
    pub segment_index: u64,
}

/// Client for translating text.
pub struct TranslateClient {
    config: TranslateConfig,
    http: reqwest::Client,
}

impl TranslateClient {
    /// Create a new translation client.
    pub fn new(config: TranslateConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(config.timeout_secs))
            .build()
            .expect("failed to build HTTP client");

        Self { config, http }
    }

    /// Translate text to all configured target languages.
    ///
    /// Returns one Translation per target language.
    pub async fn translate(
        &self,
        text: &str,
        source_lang: &str,
        segment_index: u64,
    ) -> Result<Vec<Translation>> {
        let mut results = Vec::with_capacity(self.config.target_languages.len());

        for target_lang in &self.config.target_languages {
            // Skip if source == target
            if target_lang == source_lang {
                continue;
            }

            let translated = match self.config.backend {
                TranslateBackend::Deepl => {
                    self.translate_deepl(text, source_lang, target_lang).await?
                }
                TranslateBackend::Openai => {
                    self.translate_openai(text, source_lang, target_lang).await?
                }
            };

            results.push(Translation {
                source_text: text.to_string(),
                source_language: source_lang.to_string(),
                target_language: target_lang.clone(),
                translated_text: translated,
                segment_index,
            });
        }

        Ok(results)
    }

    /// Translate via DeepL API.
    async fn translate_deepl(
        &self,
        text: &str,
        source_lang: &str,
        target_lang: &str,
    ) -> Result<String> {
        let api_url = self
            .config
            .api_url
            .as_deref()
            .unwrap_or("https://api-free.deepl.com/v2/translate");

        let response = self
            .http
            .post(api_url)
            .header("Authorization", format!("DeepL-Auth-Key {}", self.config.api_key))
            .form(&[
                ("text", text),
                ("source_lang", &source_lang.to_uppercase()),
                ("target_lang", &deepl_target_lang(target_lang)),
            ])
            .send()
            .await
            .context("DeepL API request failed")?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("DeepL API error {status}: {body}");
        }

        let resp: DeeplResponse = response
            .json()
            .await
            .context("failed to parse DeepL response")?;

        resp.translations
            .into_iter()
            .next()
            .map(|t| t.text)
            .context("empty DeepL response")
    }

    /// Translate via OpenAI API (ChatCompletion).
    async fn translate_openai(
        &self,
        text: &str,
        source_lang: &str,
        target_lang: &str,
    ) -> Result<String> {
        let api_url = self
            .config
            .api_url
            .as_deref()
            .unwrap_or("https://api.openai.com/v1/chat/completions");

        let source_name = language_name(source_lang);
        let target_name = language_name(target_lang);

        let body = serde_json::json!({
            "model": self.config.model,
            "messages": [
                {
                    "role": "system",
                    "content": format!(
                        "You are a real-time translator. Translate the following {source_name} text to {target_name}. \
                         Output ONLY the translated text, no explanations or formatting."
                    )
                },
                {
                    "role": "user",
                    "content": text
                }
            ],
            "temperature": 0.1,
            "max_tokens": 1024
        });

        let response = self
            .http
            .post(api_url)
            .header("Authorization", format!("Bearer {}", self.config.api_key))
            .json(&body)
            .send()
            .await
            .context("OpenAI translation request failed")?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("OpenAI API error {status}: {body}");
        }

        let resp: OpenAiChatResponse = response
            .json()
            .await
            .context("failed to parse OpenAI response")?;

        resp.choices
            .into_iter()
            .next()
            .map(|c| c.message.content.trim().to_string())
            .context("empty OpenAI response")
    }
}

// ---- DeepL response types ----

#[derive(Deserialize)]
struct DeeplResponse {
    translations: Vec<DeeplTranslation>,
}

#[derive(Deserialize)]
struct DeeplTranslation {
    text: String,
}

/// DeepL uses specific target language codes.
fn deepl_target_lang(lang: &str) -> String {
    match lang {
        "en" => "EN-US".to_string(),
        "pt" => "PT-BR".to_string(),
        _ => lang.to_uppercase(),
    }
}

// ---- OpenAI response types ----

#[derive(Deserialize)]
struct OpenAiChatResponse {
    choices: Vec<OpenAiChoice>,
}

#[derive(Deserialize)]
struct OpenAiChoice {
    message: OpenAiMessage,
}

#[derive(Deserialize)]
struct OpenAiMessage {
    content: String,
}

/// Map ISO 639-1 codes to human-readable language names.
fn language_name(code: &str) -> &str {
    match code {
        "ko" => "Korean",
        "en" => "English",
        "ja" => "Japanese",
        "zh" => "Chinese",
        "es" => "Spanish",
        "fr" => "French",
        "de" => "German",
        "pt" => "Portuguese",
        "ru" => "Russian",
        "ar" => "Arabic",
        "hi" => "Hindi",
        "vi" => "Vietnamese",
        "th" => "Thai",
        "id" => "Indonesian",
        _ => code,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_deepl_target_lang_mapping() {
        assert_eq!(deepl_target_lang("en"), "EN-US");
        assert_eq!(deepl_target_lang("ja"), "JA");
        assert_eq!(deepl_target_lang("ko"), "KO");
    }

    #[test]
    fn test_language_name() {
        assert_eq!(language_name("ko"), "Korean");
        assert_eq!(language_name("en"), "English");
        assert_eq!(language_name("ja"), "Japanese");
        assert_eq!(language_name("xx"), "xx");
    }

    #[test]
    fn test_translation_serialization() {
        let t = Translation {
            source_text: "안녕하세요".to_string(),
            source_language: "ko".to_string(),
            target_language: "en".to_string(),
            translated_text: "Hello".to_string(),
            segment_index: 0,
        };
        let json = serde_json::to_string(&t).unwrap();
        assert!(json.contains("Hello"));
        assert!(json.contains("\"target_language\":\"en\""));
    }

    #[test]
    fn test_translate_config_defaults() {
        let config = TranslateConfig {
            backend: TranslateBackend::Deepl,
            api_key: "test".to_string(),
            target_languages: vec!["en".to_string(), "ja".to_string()],
            source_language: Some("ko".to_string()),
            api_url: None,
            model: default_translate_model(),
            timeout_secs: default_translate_timeout(),
        };
        assert_eq!(config.model, "gpt-4o-mini");
        assert_eq!(config.timeout_secs, 15);
    }
}
