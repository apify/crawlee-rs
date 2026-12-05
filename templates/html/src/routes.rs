use crawlee::{EnqueueLinksOptions, HtmlContext, Router};

pub fn router(site_pattern: String) -> Router<HtmlContext> {
    let mut router = Router::new();

    router.add_default_handler(move |ctx: HtmlContext| {
        let site_pattern = site_pattern.clone();
        async move {
            tracing::info!("enqueueing new URLs");
            ctx.enqueue_links(EnqueueLinksOptions::new().include([site_pattern]).label("detail")).await?;
            Ok(())
        }
    });

    router.add_handler("detail", |ctx: HtmlContext| async move {
        // The page is parsed on first use, on a background thread; return owned data from the closure.
        let title = ctx.with_html(|doc| doc.select("title").map(|title| title.text())).await??;
        tracing::info!(url = ctx.url().as_str(), "{title}");

        ctx.push_data(&serde_json::json!({ "url": ctx.url().as_str(), "title": title })).await?;
        Ok(())
    });

    router
}
