use super::{
    client::HttpClient,
    config::{HttpMethod, ResponseTiming},
    sink::HttpSink,
    source::HttpSource,
};
use crate::{
    codec::Codec,
    error::Error,
    settings::{duration, set},
};
use serde::Deserialize;
use std::{collections::BTreeMap, fmt, net::SocketAddr, time::Duration};

/// [Settings](crate::settings) of an [`HttpClient`], converted with
/// [`HttpClient::from`]. Every field is optional.
///
/// ```toml
/// timeout = "10s"
/// headers = { "user-agent" = "billing/1.0" }
/// # bearer_token from the environment
/// ```
#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct HttpClientSettings {
    /// Headers of every request, see [`HttpClient::header`].
    pub headers: BTreeMap<String, String>,
    /// See [`HttpClient::timeout`].
    #[serde(deserialize_with = "duration::option")]
    pub timeout: Option<Duration>,
    /// See [`HttpClient::bearer_token`]. Omitted from `Debug` output.
    pub bearer_token: Option<String>,
    /// See [`HttpClient::basic_auth`].
    pub basic_auth: Option<HttpBasicAuth>,
}

/// Shows header names only, because their values can hold credentials.
impl fmt::Debug for HttpClientSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpClientSettings")
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .field("timeout", &self.timeout)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "<redacted>"),
            )
            .field("basic_auth", &self.basic_auth)
            .finish()
    }
}

/// HTTP Basic credentials, see [`HttpClient::basic_auth`].
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct HttpBasicAuth {
    /// The username.
    pub username: String,
    /// The password. Omitted from `Debug` output.
    pub password: String,
}

impl fmt::Debug for HttpBasicAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpBasicAuth")
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

impl From<HttpClientSettings> for HttpClient {
    fn from(settings: HttpClientSettings) -> Self {
        let HttpClientSettings {
            headers,
            timeout,
            bearer_token,
            basic_auth,
        } = settings;
        let mut client = HttpClient::new();
        for (name, value) in headers {
            client = client.header(name, value);
        }
        client = set(client, timeout, HttpClient::timeout);
        client = set(client, bearer_token, HttpClient::bearer_token);
        if let Some(auth) = basic_auth {
            client = client.basic_auth(auth.username, auth.password);
        }
        client
    }
}

/// [Settings](crate::settings) of an [`HttpSink`], applied with
/// [`HttpClient::sink_from`].
///
/// ```toml
/// url = "https://billing.example.com/invoices"
/// method = "put"
/// timeout = "5s"
/// ```
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct HttpSinkSettings {
    /// See [`HttpClient::sink`].
    pub url: String,
    /// See [`HttpSink::method`].
    #[serde(default)]
    pub method: Option<HttpMethod>,
    /// Headers of this sink's requests, see [`HttpSink::header`].
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// See [`HttpSink::timeout`].
    #[serde(default, deserialize_with = "duration::option")]
    pub timeout: Option<Duration>,
}

impl HttpSinkSettings {
    /// Settings for requests to `url` with every other field unset.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            method: None,
            headers: BTreeMap::new(),
            timeout: None,
        }
    }
}

/// Shows header names only, because their values can hold credentials.
impl fmt::Debug for HttpSinkSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpSinkSettings")
            .field("url", &self.url)
            .field("method", &self.method)
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl HttpClient {
    /// A sink built from settings, encoding with the codec's default value.
    /// The settings call [`sink`](Self::sink) and the [`HttpSink`] builder
    /// methods.
    pub fn sink_from<C: Default>(&self, settings: HttpSinkSettings) -> HttpSink<C> {
        let HttpSinkSettings {
            url,
            method,
            headers,
            timeout,
        } = settings;
        let mut sink = self.sink(url);
        sink = set(sink, method, HttpSink::method);
        for (name, value) in headers {
            sink = sink.header(name, value);
        }
        set(sink, timeout, HttpSink::timeout)
    }
}

/// [Settings](crate::settings) of an [`HttpSource`], converted with
/// [`HttpSource::try_from`], which binds the listener.
///
/// ```toml
/// bind = "0.0.0.0:8080"
/// max_body_bytes = 4194304
/// response = "receive"
/// ```
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct HttpSourceSettings {
    /// See [`HttpSource::new`].
    pub bind: SocketAddr,
    /// See [`HttpSource::max_body_bytes`].
    #[serde(default)]
    pub max_body_bytes: Option<usize>,
    /// See [`HttpSource::response`].
    #[serde(default)]
    pub response: Option<ResponseTiming>,
}

impl HttpSourceSettings {
    /// Settings for a listener on `bind` with every other field unset.
    pub fn new(bind: SocketAddr) -> Self {
        Self {
            bind,
            max_body_bytes: None,
            response: None,
        }
    }
}

/// Binds the listener like [`HttpSource::new`], which fails when the address
/// cannot be bound.
impl<C: Codec + Default> TryFrom<HttpSourceSettings> for HttpSource<C> {
    type Error = Error;

    fn try_from(settings: HttpSourceSettings) -> Result<Self, Error> {
        let HttpSourceSettings {
            bind,
            max_body_bytes,
            response,
        } = settings;
        let mut source = HttpSource::new(bind)?;
        source = set(source, max_body_bytes, HttpSource::max_body_bytes);
        Ok(set(source, response, HttpSource::response))
    }
}
