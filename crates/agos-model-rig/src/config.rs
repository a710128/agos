//! Constructible rig-core driver configuration and adapter.
//!
//! Spec: docs/architecture/models.md

use crate::error::map_provider_error;
use crate::mapping::input_to_rig_request;
use crate::runtime;
use crate::stream::{PreCancelledStream, RigModelStream, StreamSource};
use agos_model::{ModelDriver, ModelError, ModelInput, ModelStream};
use rig_core::DynModel;
use rig_core::operation::Completion;
use rig_core::providers::anthropic::AnthropicConfig;
use rig_core::providers::gemini::GeminiConfig;
use rig_core::providers::openai::{OpenAIConfig, Route};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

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
/// `Debug` redacts `api_key`; the credential is never stored in `RigBuildError`
/// or neutral model errors. Construction and validation perform no network I/O.
#[derive(Clone, PartialEq, Eq)]
pub struct ModelRigConfig {
    /// Provider protocol family.
    pub provider: RigProvider,
    /// Provider model identifier; must not be empty.
    pub model: String,
    /// Provider API key or compatible gateway credential; must not be empty.
    pub api_key: String,
    /// Optional API base URL override; required for [`RigProvider::OpenAiCompatible`].
    pub base_url: Option<String>,
    /// Optional overall per-call timeout.
    pub timeout: Option<Duration>,
    /// Whether requests use streaming mode (default `true`; `false` uses unary replies).
    pub stream: bool,
}

impl fmt::Debug for ModelRigConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelRigConfig")
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("api_key", &"[redacted]")
            .field("base_url", &self.base_url)
            .field("timeout", &self.timeout)
            .field("stream", &self.stream)
            .finish()
    }
}

impl ModelRigConfig {
    /// Construct configuration with provider, model identifier, and explicit API key.
    pub fn new(
        provider: RigProvider,
        model: impl Into<String>,
        api_key: impl Into<String>,
    ) -> Self {
        Self {
            provider,
            model: model.into(),
            api_key: api_key.into(),
            base_url: None,
            timeout: None,
            stream: true,
        }
    }

    /// Attach an explicit API base URL override.
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = Some(base_url.into());
        self
    }

    /// Attach an overall per-call timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Select streaming (`true`, default) or unary (`false`) completion mode.
    pub fn with_stream(mut self, stream: bool) -> Self {
        self.stream = stream;
        self
    }
}

/// Error returned while validating or constructing a [`RigModelDriver`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RigBuildError {
    message: String,
}

impl RigBuildError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for RigBuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RigBuildError {}

struct ValidatedConfig<'a> {
    model: &'a str,
    base_url: Option<&'a str>,
}

fn validate_config(config: &ModelRigConfig) -> Result<ValidatedConfig<'_>, RigBuildError> {
    let model = config.model.trim();
    if model.is_empty() {
        return Err(RigBuildError::new("rig model must not be empty"));
    }
    if config.api_key.trim().is_empty() {
        return Err(RigBuildError::new("rig api_key must not be empty"));
    }
    if config.timeout.is_some_and(|timeout| timeout.is_zero()) {
        return Err(RigBuildError::new("rig timeout must be greater than zero"));
    }
    let base_url = match config.base_url.as_deref() {
        Some(raw) => Some(validate_base_url(raw)?),
        None => None,
    };
    if config.provider == RigProvider::OpenAiCompatible && base_url.is_none() {
        return Err(RigBuildError::new(
            "openai_compatible provider requires base_url",
        ));
    }
    Ok(ValidatedConfig { model, base_url })
}

fn validate_base_url(raw: &str) -> Result<&str, RigBuildError> {
    let trimmed = raw.trim();
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"));
    match rest {
        Some(rest)
            if !rest.is_empty()
                && !rest.starts_with('/')
                && !trimmed.chars().any(char::is_whitespace) =>
        {
            Ok(trimmed)
        }
        _ => Err(RigBuildError::new(
            "rig base_url must be a non-empty http(s) URL",
        )),
    }
}

fn build_model(config: &ModelRigConfig, validated: &ValidatedConfig<'_>) -> DynModel<Completion> {
    match config.provider {
        RigProvider::OpenAi | RigProvider::OpenAiCompatible => {
            let mut provider = OpenAIConfig::new(config.api_key.clone());
            if let Some(base_url) = validated.base_url {
                provider = provider.with_base_url(base_url);
            }
            if config.provider == RigProvider::OpenAiCompatible {
                provider = provider.with_route(Route::Chat);
            }
            let client = provider.client();
            DynModel::from(client.completion(validated.model))
        }
        RigProvider::Anthropic => {
            let mut provider = AnthropicConfig::new(config.api_key.clone());
            if let Some(base_url) = validated.base_url {
                provider = provider.with_base_url(base_url);
            }
            let client = provider.client();
            DynModel::from(client.completion(validated.model))
        }
        RigProvider::Gemini => {
            let mut provider = GeminiConfig::new(config.api_key.clone());
            if let Some(base_url) = validated.base_url {
                provider = provider.with_base_url(base_url);
            }
            let client = provider.client();
            DynModel::from(client.completion(validated.model))
        }
    }
}

/// L2 [`ModelDriver`] adapter over rig-core providers.
///
/// The adapter is the only crate boundary that converts [`ModelInput`] to rig
/// types, normalizes rig streams into neutral events, maps rig/SDK errors into
/// neutral [`ModelError`] values, and observes cooperative cancellation. It
/// performs no automatic retry, persistence, Thread state updates, or storage
/// access.
#[derive(Clone)]
pub struct RigModelDriver {
    model_name: String,
    provider: RigProvider,
    model: DynModel<Completion>,
    stream_mode: bool,
    timeout: Option<Duration>,
    api_key: Arc<str>,
}

impl fmt::Debug for RigModelDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RigModelDriver")
            .field("driver_name", &RIG_DRIVER_NAME)
            .field("model_name", &self.model_name)
            .field("provider", &self.provider)
            .field("stream", &self.stream_mode)
            .field("timeout", &self.timeout)
            .field("api_key", &"[redacted]")
            .finish_non_exhaustive()
    }
}

impl RigModelDriver {
    /// Validate `config` and construct a rig-backed driver.
    ///
    /// Construction starts or reuses the process-wide shared runtime and
    /// performs no network I/O. Requests are sent only when the returned
    /// stream is polled.
    pub fn new(config: ModelRigConfig) -> Result<Self, RigBuildError> {
        let validated = validate_config(&config)?;
        let handle =
            runtime::handle().map_err(|error| RigBuildError::new(error.message().to_owned()))?;
        let _entered = handle.enter();
        let model = build_model(&config, &validated);
        Ok(Self {
            model_name: validated.model.to_owned(),
            provider: config.provider,
            model,
            stream_mode: config.stream,
            timeout: config.timeout,
            api_key: Arc::from(config.api_key.as_str()),
        })
    }

    /// Provider configured for this driver.
    pub fn provider(&self) -> RigProvider {
        self.provider
    }
}

/// Construct a rig-backed [`ModelDriver`] for composition roots.
pub fn build_rig_driver(config: ModelRigConfig) -> Result<Arc<dyn ModelDriver>, RigBuildError> {
    Ok(Arc::new(RigModelDriver::new(config)?))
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
            return Ok(Box::new(PreCancelledStream::new()));
        }
        let request = input_to_rig_request(&input)?;
        let runtime = runtime::handle()?;
        let _entered = runtime.enter();
        let source = if self.stream_mode {
            let stream = self
                .model
                .stream(request)
                .map_err(|error| map_provider_error(&error, Some(&self.api_key)))?;
            StreamSource::rig(stream)
        } else {
            StreamSource::unary(Box::pin(self.model.call(request)))
        };
        drop(_entered);
        Ok(Box::new(RigModelStream::new(
            runtime,
            source,
            cancellation,
            self.timeout,
            Arc::clone(&self.api_key),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_model::CancellationToken;
    use std::sync::Arc as StdArc;

    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_clone<T: Clone>() {}

    #[test]
    fn provider_names_round_trip() {
        for provider in [
            RigProvider::OpenAi,
            RigProvider::OpenAiCompatible,
            RigProvider::Anthropic,
            RigProvider::Gemini,
        ] {
            assert_eq!(RigProvider::parse(provider.as_str()), Some(provider));
            assert_eq!(provider.to_string(), provider.as_str());
        }
        assert_eq!(RigProvider::parse("unknown"), None);
    }

    #[test]
    fn driver_construction_validates_config_and_exposes_stable_names() {
        assert_send_sync::<RigModelDriver>();
        assert_clone::<RigModelDriver>();
        assert_send_sync::<ModelRigConfig>();

        for (provider, base_url) in [
            (RigProvider::OpenAi, None),
            (RigProvider::OpenAiCompatible, Some("http://127.0.0.1:9/v1")),
            (RigProvider::Anthropic, Some("http://127.0.0.1:9")),
            (RigProvider::Gemini, Some("http://127.0.0.1:9")),
        ] {
            let mut config = ModelRigConfig::new(provider, " test-model ", "test-key");
            if let Some(base_url) = base_url {
                config = config.with_base_url(base_url);
            }
            let driver = RigModelDriver::new(config).expect("valid config");
            assert_eq!(driver.driver_name(), "rig");
            assert_eq!(driver.model_name(), "test-model");
            assert_eq!(driver.provider(), provider);
            let cloned = driver.clone();
            assert_eq!(cloned.model_name(), "test-model");
        }

        let busy = ModelRigConfig::new(RigProvider::OpenAiCompatible, "test-model", "test-key")
            .with_base_url("http://127.0.0.1:9/v1")
            .with_timeout(Duration::from_secs(2))
            .with_stream(false);
        assert_eq!(busy.timeout, Some(Duration::from_secs(2)));
        assert!(!busy.stream);
        assert!(RigModelDriver::new(busy).is_ok());

        let built = build_rig_driver(
            ModelRigConfig::new(RigProvider::OpenAiCompatible, "test-model", "test-key")
                .with_base_url("http://127.0.0.1:9/v1"),
        )
        .expect("build");
        assert_eq!(built.driver_name(), "rig");
        assert_eq!(built.model_name(), "test-model");
    }

    #[test]
    fn config_validation_rejects_invalid_fields_without_leaking_key() {
        let secret = "sk-validation-secret";
        let cases = [
            ModelRigConfig::new(RigProvider::OpenAi, "", secret),
            ModelRigConfig::new(RigProvider::OpenAi, "   ", secret),
            ModelRigConfig::new(RigProvider::OpenAi, "m", ""),
            ModelRigConfig::new(RigProvider::OpenAi, "m", "   "),
            ModelRigConfig::new(RigProvider::OpenAiCompatible, "m", secret),
            ModelRigConfig::new(RigProvider::OpenAiCompatible, "m", secret).with_base_url("   "),
            ModelRigConfig::new(RigProvider::OpenAiCompatible, "m", secret)
                .with_base_url("ftp://example.test"),
            ModelRigConfig::new(RigProvider::OpenAi, "m", secret).with_base_url("https://"),
            ModelRigConfig::new(RigProvider::OpenAi, "m", secret)
                .with_base_url("https://example.test/v1 extra"),
            ModelRigConfig::new(RigProvider::OpenAi, "m", secret).with_timeout(Duration::ZERO),
        ];
        for config in cases {
            let error = RigModelDriver::new(config).expect_err("invalid config");
            assert!(!error.to_string().contains(secret));
            assert!(!format!("{error:?}").contains(secret));
        }
    }

    #[test]
    fn debug_output_redacts_api_key() {
        let secret = "sk-debug-secret-value";
        let config = ModelRigConfig::new(RigProvider::OpenAiCompatible, "test-model", secret)
            .with_base_url("http://127.0.0.1:9/v1");
        let config_debug = format!("{config:?}");
        assert!(!config_debug.contains(secret));
        assert!(config_debug.contains("[redacted]"));
        let driver = RigModelDriver::new(config).expect("driver");
        let driver_debug = format!("{driver:?}");
        assert!(!driver_debug.contains(secret));
        assert!(driver_debug.contains("[redacted]"));
    }

    #[test]
    fn repeated_driver_construction_and_drop_reuses_shared_runtime() {
        let before = runtime::handle().expect("runtime").id();
        for _ in 0..4 {
            let driver = RigModelDriver::new(
                ModelRigConfig::new(RigProvider::OpenAiCompatible, "test-model", "test-key")
                    .with_base_url("http://127.0.0.1:9/v1"),
            )
            .expect("driver");
            drop(driver);
        }
        let after = runtime::handle().expect("runtime").id();
        assert_eq!(before, after);
    }

    #[test]
    fn pre_cancelled_driver_stream_returns_cancelled_without_network() {
        let driver = RigModelDriver::new(
            ModelRigConfig::new(RigProvider::OpenAiCompatible, "test-model", "test-key")
                .with_base_url("http://127.0.0.1:9/v1"),
        )
        .expect("driver");
        let token = CancellationToken::new();
        token.cancel();
        let input = ModelInput::new(Vec::new()).with_cancellation(token);
        let mut stream = driver.stream(input).expect("stream starts");
        match stream.next_event() {
            Some(agos_model::ModelEvent::Error(error)) => {
                assert_eq!(error.kind(), agos_model::ModelErrorKind::Cancelled);
                assert!(!error.retryable());
                assert_eq!(error.agos_code(), Some("cancelled"));
            }
            other => panic!("expected cancelled error, got {other:?}"),
        }
        assert_eq!(stream.next_event(), None);
    }

    #[test]
    fn runtime_arc_is_shared_across_threads() {
        let driver = StdArc::new(
            RigModelDriver::new(
                ModelRigConfig::new(RigProvider::OpenAiCompatible, "test-model", "test-key")
                    .with_base_url("http://127.0.0.1:9/v1"),
            )
            .expect("driver"),
        );
        let other = StdArc::clone(&driver);
        let handle = std::thread::spawn(move || other.model_name().to_owned());
        assert_eq!(handle.join().expect("thread"), "test-model");
        assert_eq!(driver.driver_name(), "rig");
    }
}
