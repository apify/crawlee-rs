//! [`FileDownload`]: a crawler that downloads files, handing the handler the response with its
//! body still unread, as `FileDownload` of Crawlee for JS does.
//!
//! The request is sent as it is (method, headers and payload) with the session's proxy and
//! cookies. Unlike [`HttpCrawler`](crate::HttpCrawler), no status code or content type fails it,
//! and the download has no timeout of its own: the request handler timeout covers reading the
//! body. A body the handler does not read is dropped with the context, which closes the
//! connection; so does a failing handler.

use std::ops::{Deref, DerefMut};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use http::{HeaderMap, StatusCode};
use url::Url;

use crawlee_basic::send_request::SendRequestOptions;
use crawlee_basic::{BasicContext, BasicCrawlerBuilder, CrawlingContext, Middleware};
use crawlee_http_client::{HttpClientError, ResponseBody, SendOptions, StreamingResponse};

use crate::http::ContentType;

/// Options of [`FileDownload`] (`FileDownloadOptions`).
#[derive(Clone, Debug, Default)]
pub struct FileDownloadOptions {
    /// Do not verify TLS certificates.
    pub ignore_tls_errors: bool,
}

/// The context of a [`FileDownload`] handler (`FileDownloadCrawlingContext`): the basic context
/// and the response, whose body the handler reads.
pub struct FileDownloadContext {
    basic: BasicContext,
    status: StatusCode,
    headers: HeaderMap,
    url: Url,
    content_type: ContentType,
    body: ResponseBody,
}

impl FileDownloadContext {
    pub fn status(&self) -> StatusCode {
        self.status
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The URL the response came from, after redirects (also set as the request's URL).
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// The type and charset of the response (`contentType`).
    pub fn content_type(&self) -> &ContentType {
        &self.content_type
    }

    /// The body, to read chunk by chunk with [`ResponseBody::chunk`].
    pub fn body(&mut self) -> &mut ResponseBody {
        &mut self.body
    }

    /// The next chunk of the body, or `None` at its end.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>, HttpClientError> {
        self.body.chunk().await
    }

    /// The rest of the body, read into memory.
    pub async fn bytes(&mut self) -> Result<Bytes, HttpClientError> {
        let mut buffer = BytesMut::new();
        while let Some(chunk) = self.body.chunk().await? {
            buffer.extend_from_slice(&chunk);
        }
        Ok(buffer.freeze())
    }
}

impl Deref for FileDownloadContext {
    type Target = BasicContext;
    fn deref(&self) -> &BasicContext {
        &self.basic
    }
}

impl DerefMut for FileDownloadContext {
    fn deref_mut(&mut self) -> &mut BasicContext {
        &mut self.basic
    }
}

impl CrawlingContext for FileDownloadContext {
    fn basic(&self) -> &BasicContext {
        &self.basic
    }
    fn basic_mut(&mut self) -> &mut BasicContext {
        &mut self.basic
    }
}

/// The context pipeline of [`FileDownload`]: sends the request and stops at the headers.
pub struct FileDownloadPipeline {
    options: FileDownloadOptions,
}

#[async_trait]
impl Middleware<BasicContext> for FileDownloadPipeline {
    type Out = FileDownloadContext;

    async fn run(&self, mut ctx: BasicContext) -> anyhow::Result<FileDownloadContext> {
        // The request as it is (`intoFetchAPIRequest`): its URL, method, headers and payload.
        let request = SendRequestOptions::new().build_request(ctx.request())?;
        let session_proxy = ctx.session().and_then(|session| session.proxy_info());
        let send_options = SendOptions {
            // The session's proxy, as JS hands the client the session.
            proxy_url: session_proxy.map(crawlee_basic::ProxyInfo::proxy_url).transpose()?,
            cookie_jar: ctx.session().map(|session| session.cookie_jar().clone()),
            // No timeout: the download takes what it takes, within the handler's timeout, which
            // ends it.
            timeout: None,
            has_deadline: true,
            ignore_tls_errors: self.options.ignore_tls_errors
                || session_proxy.is_some_and(|proxy| proxy.ignore_tls_errors),
            fingerprint: ctx.session().and_then(|session| session.fingerprint_handle()),
            ..SendOptions::default()
        };
        let StreamingResponse { status, headers, url, body, .. } =
            ctx.http_client().send_request_streaming(request, &send_options).await?;
        let content_type = ContentType::from_response(&headers, &url);
        // As in JS, the request takes the URL the response came from.
        ctx.request_mut().url = url.to_string();
        Ok(FileDownloadContext { basic: ctx, status, headers, url, content_type, body })
    }
}

/// A crawler that downloads files (`FileDownload`); see the [module documentation](self).
///
/// ```no_run
/// use crawlee_http::file_download::{FileDownload, FileDownloadContext};
///
/// # async fn run() -> anyhow::Result<()> {
/// let crawler = FileDownload::builder()
///     .request_handler(|mut ctx: FileDownloadContext| async move {
///         let mut size = 0;
///         while let Some(chunk) = ctx.chunk().await? {
///             size += chunk.len();
///         }
///         ctx.push_data(&serde_json::json!({ "url": ctx.url().as_str(), "size": size })).await?;
///         Ok(())
///     })
///     .build()?;
/// crawler.run(["https://example.com/file.pdf"]).await?;
/// # Ok(())
/// # }
/// ```
pub struct FileDownload;

impl FileDownload {
    pub fn builder() -> BasicCrawlerBuilder<FileDownloadPipeline> {
        Self::builder_with_options(FileDownloadOptions::default())
    }

    pub fn builder_with_options(options: FileDownloadOptions) -> BasicCrawlerBuilder<FileDownloadPipeline> {
        BasicCrawlerBuilder::with_pipeline(FileDownloadPipeline { options })
    }
}
