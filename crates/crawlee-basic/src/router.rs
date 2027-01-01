//! Routes requests to handlers by `request.user_data.label`.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crawlee_core::Request;
use crawlee_core::errors::RequestValidationError;

use crate::context::CrawlingContext;
use crate::errors::MissingRouteError;
use crate::handler::{BoxFuture, RequestHandler};

type Route<C> = Arc<dyn RequestHandler<C>>;
type Middleware<C> = Arc<dyn Fn(C) -> BoxFuture<anyhow::Result<C>> + Send + Sync>;
/// Checks the `user_data` of a request against a typed route and replaces it with the parsed
/// value; the error says what is wrong.
type RouteValidator = Arc<dyn Fn(&mut Request) -> Result<(), String> + Send + Sync>;

/// Parses the `user_data` of `request` into `T` and replaces it with the parsed value, its
/// `label` kept (`validateUserData`). As in JS, `label` is left out of what is parsed, unless `T`
/// asks for it.
fn coerce_user_data<T: Serialize + DeserializeOwned>(request: &mut Request) -> Result<T, String> {
    let label = request.user_data.get("label").cloned();
    let mut rest = request.user_data.clone();
    rest.remove("label");
    let parsed = match T::deserialize(Value::Object(rest)) {
        Ok(parsed) => parsed,
        Err(err) if label.is_some() && err.to_string().contains("`label`") => {
            T::deserialize(Value::Object(request.user_data.clone())).map_err(|err| err.to_string())?
        }
        Err(err) => return Err(err.to_string()),
    };
    let Value::Object(mut user_data) = serde_json::to_value(&parsed).map_err(|err| err.to_string())? else {
        return Err("the parsed user data is not an object".to_owned());
    };
    match label {
        Some(label) => user_data.insert("label".to_owned(), label),
        None => user_data.remove("label"),
    };
    request.user_data = user_data;
    Ok(parsed)
}

/// Dispatches requests to handlers by label, falling back to the default handler.
///
/// Routes can be added at any time, also while a crawler runs: clones of a router share their
/// routes, so the one a crawler was given (or its own default, [`BasicCrawler::router`]) takes
/// routes after the crawler is built.
///
/// [`BasicCrawler::router`]: crate::BasicCrawler::router
///
/// ```
/// use crawlee_basic::{BasicContext, Router};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Serialize)]
/// struct Detail {
///     category: String,
/// }
///
/// let router = Router::<BasicContext>::new();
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
    inner: Arc<RwLock<Routes<C>>>,
}

impl<C> Clone for Router<C> {
    fn clone(&self) -> Self {
        Router { inner: self.inner.clone() }
    }
}

struct Routes<C> {
    routes: HashMap<String, Route<C>>,
    default: Option<Route<C>>,
    /// Handler timeouts of the routes that override the crawler's.
    timeouts: HashMap<Option<String>, Duration>,
    middlewares: Vec<Middleware<C>>,
    /// The `user_data` checks of the typed routes, by label.
    validators: HashMap<String, RouteValidator>,
    /// The `user_data` check of a typed default route (the `[defaultRoute]` schema).
    default_validator: Option<RouteValidator>,
}

impl<C> Default for Router<C> {
    fn default() -> Self {
        let routes = Routes {
            routes: HashMap::new(),
            default: None,
            timeouts: HashMap::new(),
            middlewares: Vec::new(),
            validators: HashMap::new(),
            default_validator: None,
        };
        Router { inner: Arc::new(RwLock::new(routes)) }
    }
}

impl<C> Routes<C> {
    fn route_for(&self, label: Option<&str>) -> Result<&Route<C>, MissingRouteError> {
        label
            .and_then(|label| self.routes.get(label))
            .or(self.default.as_ref())
            .ok_or_else(|| MissingRouteError { label: label.unwrap_or("undefined").to_owned() })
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
    pub fn add_handler(&self, label: impl Into<String>, handler: impl RequestHandler<C>) -> &Self {
        let label = label.into();
        let mut routes = self.inner.write();
        assert!(!routes.routes.contains_key(&label), "Route for label '{label}' is already defined!");
        routes.routes.insert(label, Arc::new(handler));
        self
    }

    /// Routes the requests without a label, or with a label without a route, to `handler`.
    ///
    /// # Panics
    ///
    /// If there already is a default route, as Crawlee for JS throws.
    pub fn add_default_handler(&self, handler: impl RequestHandler<C>) -> &Self {
        let mut routes = self.inner.write();
        assert!(routes.default.is_none(), "Default route is already defined!");
        routes.default = Some(Arc::new(handler));
        self
    }

    /// Like [`add_handler`](Self::add_handler), with a handler timeout of its own instead of the
    /// crawler's `request_handler_timeout` (`requestHandlerTimeoutSecs` of `RouteOptions`).
    pub fn add_handler_with_timeout(
        &self,
        label: impl Into<String>,
        handler: impl RequestHandler<C>,
        timeout: Duration,
    ) -> &Self {
        let label = label.into();
        self.add_handler(label.clone(), handler);
        self.inner.write().timeouts.insert(Some(label), timeout);
        self
    }

    /// Like [`add_default_handler`](Self::add_default_handler), with a handler timeout of its own.
    pub fn add_default_handler_with_timeout(&self, handler: impl RequestHandler<C>, timeout: Duration) -> &Self {
        self.add_default_handler(handler);
        self.inner.write().timeouts.insert(None, timeout);
        self
    }

    /// Adds a handler that receives the request's `user_data` deserialized into `T`, like a
    /// route with a schema in Crawlee for JS. A request whose data does not deserialize fails with
    /// a [`RequestValidationError`], not retried: when it is added to the crawler (by
    /// `add_requests`, `run` or `enqueue_links` of the crawler or a context), and else when it is
    /// handled. The `user_data` of the request is replaced with `T` serialized, its `label` kept,
    /// so the queue holds (and the handler sees) the parsed values, defaults filled in.
    pub fn add_typed_handler<T, F, Fut>(&self, label: impl Into<String>, handler: F) -> &Self
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: Fn(C, T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let label = label.into();
        let route_label = label.clone();
        let handler = Arc::new(handler);
        self.add_handler(label.clone(), move |mut ctx: C| {
            let handler = handler.clone();
            let parsed = coerce_user_data::<T>(ctx.basic_mut().request_mut());
            let route_label = route_label.clone();
            async move {
                let data = parsed.map_err(|issues| RequestValidationError { label: route_label, issues })?;
                handler(ctx, data).await
            }
        });
        self.inner
            .write()
            .validators
            .insert(label, Arc::new(|request: &mut Request| coerce_user_data::<T>(request).map(drop)));
        self
    }

    /// Like [`add_typed_handler`](Self::add_typed_handler), for the default route (a route map
    /// with a `[defaultRoute]` schema in Crawlee for JS): requests without a label, or with a label
    /// without a route of its own, are checked against `T`.
    ///
    /// # Panics
    ///
    /// If there already is a default route, as Crawlee for JS throws.
    pub fn add_typed_default_handler<T, F, Fut>(&self, handler: F) -> &Self
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: Fn(C, T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.add_default_handler(move |mut ctx: C| {
            let handler = handler.clone();
            let request = ctx.basic_mut().request_mut();
            let label = request.label().unwrap_or("undefined").to_owned();
            let parsed = coerce_user_data::<T>(request);
            async move {
                let data = parsed.map_err(|issues| RequestValidationError { label, issues })?;
                handler(ctx, data).await
            }
        });
        self.inner.write().default_validator =
            Some(Arc::new(|request: &mut Request| coerce_user_data::<T>(request).map(drop)));
        self
    }

    /// Runs `middleware` before the handler of every request (`router.use()`), in the order they
    /// were added. A middleware gets the context and hands it on, possibly changed; an error fails
    /// the request without running the handler. The route is chosen by the label the request had
    /// before the middlewares ran, and a typed route's `user_data` is parsed before them, as in
    /// Crawlee for JS.
    ///
    /// ```
    /// use crawlee_basic::{BasicContext, Router};
    ///
    /// let router = Router::<BasicContext>::new();
    /// router.use_middleware(|ctx: BasicContext| async move {
    ///     tracing::info!("Handling {}", ctx.request().url);
    ///     Ok(ctx)
    /// });
    /// ```
    pub fn use_middleware<F, Fut>(&self, middleware: F) -> &Self
    where
        F: Fn(C) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<C>> + Send + 'static,
    {
        self.inner.write().middlewares.push(Arc::new(move |ctx| Box::pin(middleware(ctx))));
        self
    }

    /// The handler of requests labeled `label` (`getHandler`): its route's, else the default
    /// route's. Its timeout is [`timeout_for`](RequestHandler::timeout_for).
    pub fn get_handler(&self, label: Option<&str>) -> Result<Arc<dyn RequestHandler<C>>, MissingRouteError> {
        self.inner.read().route_for(label).cloned()
    }
}

impl<C: CrawlingContext> RequestHandler<C> for Router<C> {
    fn handle(&self, ctx: C) -> BoxFuture<anyhow::Result<()>> {
        let request = ctx.basic().request();
        let label = request.label();
        tracing::debug!(label, url = request.loaded_url.as_deref().unwrap_or(&request.url), "Page opened.");
        let routes = self.inner.read();
        let route = routes.route_for(label).cloned();
        if routes.middlewares.is_empty() {
            drop(routes);
            return match route {
                Ok(route) => route.handle(ctx),
                Err(err) => Box::pin(async move { Err(err.into()) }),
            };
        }
        let middlewares = routes.middlewares.clone();
        // The request is checked against its typed route before the middlewares run, as in JS
        // (`#validateRequest`): they see the parsed `user_data`, and do not run for an invalid one.
        let validate = match label.filter(|label| routes.routes.contains_key(*label)) {
            Some(label) => routes.validators.get(label).cloned(),
            None => routes.default_validator.clone(),
        };
        let label = label.unwrap_or("undefined").to_owned();
        drop(routes);
        Box::pin(async move {
            let mut ctx = ctx;
            if let Some(validate) = validate {
                validate(ctx.basic_mut().request_mut()).map_err(|issues| RequestValidationError { label, issues })?;
            }
            for middleware in middlewares {
                ctx = middleware(ctx).await?;
            }
            // A missing route fails only after the middlewares ran, as in JS.
            route?.handle(ctx).await
        })
    }

    /// The route's timeout; a label without a route of its own gets the default route's.
    fn timeout_for(&self, label: Option<&str>) -> Option<Duration> {
        let routes = self.inner.read();
        match label.filter(|label| routes.routes.contains_key(*label)) {
            Some(label) => routes.timeouts.get(&Some(label.to_owned())).copied(),
            None => routes.timeouts.get(&None).copied(),
        }
    }

    fn labels(&self) -> Vec<String> {
        let mut labels: Vec<String> = self.inner.read().routes.keys().cloned().collect();
        labels.sort();
        labels
    }

    fn max_timeout(&self) -> Option<Duration> {
        self.inner.read().timeouts.values().copied().max()
    }

    /// The check of the route a request's label leads to, if it is a typed one (`getSchema`). A
    /// label without a route of its own, or no label, leads to the default route. Routes added
    /// later are checked too.
    fn user_data_validator(&self) -> Option<crate::handler::UserDataValidator> {
        let inner = self.inner.clone();
        Some(Arc::new(move |request: &mut Request| {
            let label = request.label().map(str::to_owned);
            let label = label.as_deref();
            let routes = inner.read();
            let validate = match label {
                Some(label) if routes.routes.contains_key(label) => routes.validators.get(label),
                _ => routes.default_validator.as_ref(),
            };
            match validate {
                Some(validate) => validate(request).map_err(|issues| RequestValidationError {
                    label: label.unwrap_or("undefined").to_owned(),
                    issues,
                }),
                None => Ok(()),
            }
        }))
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
        let router = Router::<BasicContext>::new();
        router.add_handler("DETAIL", |_ctx: BasicContext| async move { Ok(()) });
        router.add_handler_with_timeout("DETAIL", |_ctx: BasicContext| async move { Ok(()) }, Duration::from_secs(1));
    }

    #[test]
    #[should_panic(expected = "Default route is already defined!")]
    fn a_second_default_route_panics() {
        let router = Router::<BasicContext>::new();
        router.add_default_handler(|_ctx: BasicContext| async move { Ok(()) });
        router.add_default_handler(|_ctx: BasicContext| async move { Ok(()) });
    }
}
