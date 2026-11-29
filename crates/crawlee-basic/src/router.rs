//! Routes requests to handlers by `request.user_data.label`.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;

use crawlee_core::errors::NonRetryableError;

use crate::context::CrawlingContext;
use crate::errors::MissingRouteError;
use crate::handler::{BoxFuture, RequestHandler};

type Route<C> = Arc<dyn RequestHandler<C>>;
type Middleware<C> = Arc<dyn Fn(C) -> BoxFuture<anyhow::Result<C>> + Send + Sync>;

/// Dispatches requests to handlers by label, falling back to the default handler.
///
/// ```
/// use crawlee_basic::{BasicContext, Router};
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Detail {
///     category: String,
/// }
///
/// let mut router = Router::<BasicContext>::new();
/// router.add_default_handler(|ctx: BasicContext| async move {
///     println!("listing {}", ctx.request().url);
///     Ok(())
/// });
/// router.add_typed_handler("DETAIL", |ctx: BasicContext, data: Detail| async move {
///     println!("{} in {}", ctx.request().url, data.category);
///     Ok(())
/// });
/// ```
pub struct Router<C> {
    routes: HashMap<String, Route<C>>,
    default: Option<Route<C>>,
    /// Handler timeouts of the routes that override the crawler's.
    timeouts: HashMap<Option<String>, Duration>,
    middlewares: Vec<Middleware<C>>,
}

impl<C> Default for Router<C> {
    fn default() -> Self {
        Router { routes: HashMap::new(), default: None, timeouts: HashMap::new(), middlewares: Vec::new() }
    }
}

impl<C: CrawlingContext> Router<C> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Routes the requests labeled `label` to `handler`.
    ///
    /// # Panics
    ///
    /// If `label` already has a route, as Crawlee for JS throws.
    pub fn add_handler(&mut self, label: impl Into<String>, handler: impl RequestHandler<C>) -> &mut Self {
        let label = label.into();
        assert!(!self.routes.contains_key(&label), "Route for label '{label}' is already defined!");
        self.routes.insert(label, Arc::new(handler));
        self
    }

    /// Routes the requests without a label, or with a label without a route, to `handler`.
    ///
    /// # Panics
    ///
    /// If there already is a default route, as Crawlee for JS throws.
    pub fn add_default_handler(&mut self, handler: impl RequestHandler<C>) -> &mut Self {
        assert!(self.default.is_none(), "Default route is already defined!");
        self.default = Some(Arc::new(handler));
        self
    }

    /// Like [`add_handler`](Self::add_handler), with a handler timeout of its own instead of the
    /// crawler's `request_handler_timeout` (`requestHandlerTimeoutSecs` of `RouteOptions`).
    pub fn add_handler_with_timeout(
        &mut self,
        label: impl Into<String>,
        handler: impl RequestHandler<C>,
        timeout: Duration,
    ) -> &mut Self {
        let label = label.into();
        self.timeouts.insert(Some(label.clone()), timeout);
        self.add_handler(label, handler)
    }

    /// Like [`add_default_handler`](Self::add_default_handler), with a handler timeout of its own.
    pub fn add_default_handler_with_timeout(
        &mut self,
        handler: impl RequestHandler<C>,
        timeout: Duration,
    ) -> &mut Self {
        self.timeouts.insert(None, timeout);
        self.add_default_handler(handler)
    }

    /// Adds a handler that receives the request's `user_data` deserialized into `T`. A request
    /// whose data does not match fails without retries, like a failed schema validation in
    /// Crawlee for JS.
    pub fn add_typed_handler<T, F, Fut>(&mut self, label: impl Into<String>, handler: F) -> &mut Self
    where
        T: DeserializeOwned + Send + 'static,
        F: Fn(C, T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let label = label.into();
        let route_label = label.clone();
        let handler = Arc::new(handler);
        self.add_handler(label, move |ctx: C| {
            let handler = handler.clone();
            let parsed = ctx.basic().request().user_data_as::<T>();
            let route_label = route_label.clone();
            async move {
                let data = parsed.map_err(|err| {
                    NonRetryableError::new(format!("Invalid userData for route '{route_label}': {err}"))
                })?;
                handler(ctx, data).await
            }
        })
    }

    /// Runs `middleware` before the handler of every request (`router.use()`), in the order they
    /// were added. A middleware gets the context and hands it on, possibly changed; an error fails
    /// the request without running the handler. The route is chosen by the label the request had
    /// before the middlewares ran, as in Crawlee for JS.
    ///
    /// ```
    /// use crawlee_basic::{BasicContext, Router};
    ///
    /// let mut router = Router::<BasicContext>::new();
    /// router.use_middleware(|ctx: BasicContext| async move {
    ///     tracing::info!("Handling {}", ctx.request().url);
    ///     Ok(ctx)
    /// });
    /// ```
    pub fn use_middleware<F, Fut>(&mut self, middleware: F) -> &mut Self
    where
        F: Fn(C) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<C>> + Send + 'static,
    {
        self.middlewares.push(Arc::new(move |ctx| Box::pin(middleware(ctx))));
        self
    }

    fn route_for(&self, label: Option<&str>) -> Result<&Route<C>, MissingRouteError> {
        label
            .and_then(|label| self.routes.get(label))
            .or(self.default.as_ref())
            .ok_or_else(|| MissingRouteError { label: label.unwrap_or("undefined").to_owned() })
    }
}

impl<C: CrawlingContext> RequestHandler<C> for Router<C> {
    fn handle(&self, ctx: C) -> BoxFuture<anyhow::Result<()>> {
        let route = self.route_for(ctx.basic().request().label()).cloned();
        if self.middlewares.is_empty() {
            return match route {
                Ok(route) => route.handle(ctx),
                Err(err) => Box::pin(async move { Err(err.into()) }),
            };
        }
        let middlewares = self.middlewares.clone();
        Box::pin(async move {
            let mut ctx = ctx;
            for middleware in middlewares {
                ctx = middleware(ctx).await?;
            }
            // A missing route fails only after the middlewares ran, as in JS.
            route?.handle(ctx).await
        })
    }

    /// The route's timeout; a label without a route of its own gets the default route's.
    fn timeout_for(&self, label: Option<&str>) -> Option<Duration> {
        match label.filter(|label| self.routes.contains_key(*label)) {
            Some(label) => self.timeouts.get(&Some(label.to_owned())).copied(),
            None => self.timeouts.get(&None).copied(),
        }
    }

    fn max_timeout(&self) -> Option<Duration> {
        self.timeouts.values().copied().max()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BasicContext;

    /// A label registered twice is a programmer error, which JS throws synchronously.
    #[test]
    #[should_panic(expected = "Route for label 'DETAIL' is already defined!")]
    fn a_duplicate_label_panics() {
        let mut router = Router::<BasicContext>::new();
        router.add_handler("DETAIL", |_ctx: BasicContext| async move { Ok(()) });
        router.add_handler_with_timeout("DETAIL", |_ctx: BasicContext| async move { Ok(()) }, Duration::from_secs(1));
    }

    #[test]
    #[should_panic(expected = "Default route is already defined!")]
    fn a_second_default_route_panics() {
        let mut router = Router::<BasicContext>::new();
        router.add_default_handler(|_ctx: BasicContext| async move { Ok(()) });
        router.add_default_handler(|_ctx: BasicContext| async move { Ok(()) });
    }
}
