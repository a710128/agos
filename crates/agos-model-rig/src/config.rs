//! Constructible rig-core driver configuration and adapter.
//!
//! Spec: docs/architecture/models.md

use crate::error::map_provider_error;
use crate::mapping::input_to_rig_request;
use crate::stream::RigModelStream;
use agos_model::{ModelDriver, ModelError, ModelInput, ModelStream};
use rig_core::driver::Model;
use rig_core::error::ProviderError;
use rig_core::providers::anthropic::{AnthropicConfig, Messages};
use rig_core::providers::gemini::GeminiConfig;
use rig_core::providers::gemini::completion::GenerateContent;
use rig_core::providers::openai::wire::OpenAiWire;
use rig_core::providers::openai::{OpenAIConfig, Route};
use rig_core::streaming::Streamed;
use std::fmt;

/// Stable driver identifier reported by [`RigModelDriver`].
pub const RIG_DRIVER_NAME: &str = "rig";

/// Protocol family selected for a [`RigModelDriver`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RigProvider {
    /// OpenAI official API using the configured completion route.
    OpenAi,
    /// OpenAI-compatible endpoint using Chat Completions with an explicit base URL.
    OpenAiCompatible,
    /// Anthropic Messages API.
    Anthropic,
    /// Google Gemini generateContent API.
    Gemini,
}

impl RigProvider {
    /// Stable lowercase provider name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::OpenAiCompatible => "openai_compatible",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
        }
    }

    /// Parse a stable lowercase provider name.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "openai" => Some(Self::OpenAi),
            "openai_compatible" => Some(Self::OpenAiCompatible),
            "anthropic" => Some(Self::Anthropic),
            "gemini" => Some(Self::Gemini),
            _ => None,
        }
    }
}

impl fmt::Display for RigProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Programmatic configuration for one [`RigModelDriver`].
///
/// M2 keeps mock-script configuration as the server default and does not add
/// provider keys to `config.toml`; M4 wires real provider configuration from
/// the application composition root into this type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RigModelConfig {
    /// Provider protocol family.
    pub provider: RigProvider,
    /// Provider model identifier.
    pub model: String,
    /// Optional API base URL override.
    pub base_url: Option<String>,
    /// Provider API key / compatible gateway credential.
    pub api_key: String,
}

impl RigModelConfig {
    /// Construct configuration with the provider, model identifier, and API key.
    pub fn new(
        provider: RigProvider,
        model: impl Into<String>,
        api_key: impl Into<String>,
    ) -> Self {
        Self {
            provider,
            model: model.into(),
            base_url: None,
            api_key: api_key.into(),
        }
    }

    /// Attach an explicit API base URL override.
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = Some(base_url.into());
        self
    }
}

/// Error returned while validating or constructing a [`RigModelDriver`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RigConfigError {
    message: String,
}

impl RigConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for RigConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RigConfigError {}

enum RigBackend {
    OpenAi(Box<Model<OpenAiWire>>),
    Anthropic(Box<Model<Messages>>),
    Gemini(Box<Model<GenerateContent>>),
}

impl RigBackend {
    fn start(
        &self,
        request: rig_core::completion::CompletionRequest,
    ) -> Result<Streamed<rig_core::operation::Completion>, Box<ProviderError>> {
        match self {
            Self::OpenAi(model) => model.stream(request),
            Self::Anthropic(model) => model.stream(request),
            Self::Gemini(model) => model.stream(request),
        }
        .map_err(Box::new)
    }
}

/// L2 `ModelDriver` adapter over `rig-core` providers.
///
/// The adapter is the only crate boundary that converts [`ModelInput`] to
/// rig types, normalizes rig streams into neutral events, maps rig/SDK errors
/// into neutral [`ModelError`] values, and observes cooperative cancellation.
/// It performs no automatic retry, persistence, Thread state updates, or
/// storage access.
pub struct RigModelDriver {
    model_name: String,
    provider: RigProvider,
    backend: RigBackend,
}

impl fmt::Debug for RigModelDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RigModelDriver")
            .field("driver_name", &RIG_DRIVER_NAME)
            .field("model_name", &self.model_name)
            .field("provider", &self.provider)
            .finish_non_exhaustive()
    }
}

impl RigModelDriver {
    /// Validate `config` and construct a rig-backed driver.
    ///
    /// Construction performs no network I/O. Requests are sent only when
    /// [`ModelDriver::stream`] polls the returned stream.
    pub fn new(config: RigModelConfig) -> Result<Self, RigConfigError> {
        let model = validate_config(&config)?;
        let backend = match config.provider {
            RigProvider::OpenAi | RigProvider::OpenAiCompatible => {
                let mut provider = OpenAIConfig::new(config.api_key.clone());
                if let Some(base_url) = &config.base_url {
                    provider = provider.with_base_url(base_url.clone());
                }
                if config.provider == RigProvider::OpenAiCompatible {
                    provider = provider.with_route(Route::Chat);
                }
                RigBackend::OpenAi(Box::new(provider.client().completion(model.clone())))
            }
            RigProvider::Anthropic => {
                let mut provider = AnthropicConfig::new(config.api_key.clone());
                if let Some(base_url) = &config.base_url {
                    provider = provider.with_base_url(base_url);
                }
                RigBackend::Anthropic(Box::new(provider.client().completion(model.clone())))
            }
            RigProvider::Gemini => {
                let mut provider = GeminiConfig::new(config.api_key.clone());
                if let Some(base_url) = &config.base_url {
                    provider = provider.with_base_url(base_url.clone());
                }
                RigBackend::Gemini(Box::new(provider.client().completion(model.clone())))
            }
        };
        Ok(Self {
            model_name: model,
            provider: config.provider,
            backend,
        })
    }

    /// Provider configured for this driver.
    pub fn provider(&self) -> RigProvider {
        self.provider
    }
}

fn validate_config(config: &RigModelConfig) -> Result<String, RigConfigError> {
    let model = config.model.trim();
    if model.is_empty() {
        return Err(RigConfigError::new("rig model must not be empty"));
    }
    if config.api_key.trim().is_empty() {
        return Err(RigConfigError::new("rig api_key must not be empty"));
    }
    if config.provider == RigProvider::OpenAiCompatible
        && config
            .base_url
            .as_deref()
            .is_none_or(|base_url| base_url.trim().is_empty())
    {
        return Err(RigConfigError::new(
            "openai_compatible provider requires a non-empty base_url",
        ));
    }
    if let Some(base_url) = &config.base_url
        && base_url.trim().is_empty()
    {
        return Err(RigConfigError::new("rig base_url must not be empty"));
    }
    Ok(model.to_owned())
}

#[cfg(test)]
impl RigModelDriver {
    pub(crate) fn new_with_http_client_for_test(
        config: RigModelConfig,
        http: impl rig_core::http_client::HttpClientExt + 'static,
    ) -> Result<Self, RigConfigError> {
        let model = validate_config(&config)?;
        let provider = match config.provider {
            RigProvider::OpenAi | RigProvider::OpenAiCompatible => {
                let mut provider = OpenAIConfig::new(config.api_key.clone());
                if let Some(base_url) = &config.base_url {
                    provider = provider.with_base_url(base_url.clone());
                }
                if config.provider == RigProvider::OpenAiCompatible {
                    provider = provider.with_route(Route::Chat);
                }
                RigBackend::OpenAi(Box::new(provider.connect(http).completion(model.clone())))
            }
            _ => panic!("test HTTP client injection supports OpenAI-compatible providers only"),
        };
        Ok(Self {
            model_name: model,
            provider: config.provider,
            backend: provider,
        })
    }
}

impl ModelDriver for RigModelDriver {
    fn driver_name(&self) -> &str {
        RIG_DRIVER_NAME
    }

    fn model_name(&self) -> &str {
        &self.model_name
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let cancellation = input.cancellation().clone();
        if cancellation.is_cancelled() {
            return Ok(Box::new(crate::stream::PreCancelledStream::new()));
        }
        let request = input_to_rig_request(&input)?;
        let stream = self
            .backend
            .start(request)
            .map_err(|error| map_provider_error(&error))?;
        let runtime = crate::runtime::handle()?;
        Ok(Box::new(RigModelStream::new(runtime, stream, cancellation)))
    }
}
