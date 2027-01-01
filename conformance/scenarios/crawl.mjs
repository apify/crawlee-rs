// Runs one scenario with the CheerioCrawler of Crawlee for JS, from its sources, and prints what
// happened as one JSON line. `compare.mjs` calls it; `crates/crawlee/examples/crawl_scenario.rs` is
// the counterpart, and the two have to take the same steps and options.

import { readFileSync, writeSync } from 'node:fs';
import { register } from 'node:module';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

import { withHosts } from './fixture-server.mjs';

register(new URL('../oracle/ts-resolve.mjs', import.meta.url).href);
const index = join(resolve(process.env.CRAWLEE_JS_DIR), 'packages', 'cheerio-crawler', 'src', 'index.ts');
const { CheerioCrawler, CriticalError, NonRetryableError, RetryRequestError, Router, SessionError, SessionPool } =
    await import(pathToFileURL(index).href);

const [file, port] = process.argv.slice(2);
const scenario = JSON.parse(withHosts(readFileSync(file, 'utf8'), port));
const trace = [];
const visits = {};

const errors = {
    Error,
    NonRetryable: NonRetryableError,
    Retry: RetryRequestError,
    Session: SessionError,
    Critical: CriticalError,
};
const transforms = {
    skipB: (request) => (request.url.includes('b') ? false : request),
    unchanged: () => 'unchanged',
    key: (request) => ({ ...request, uniqueKey: `k:${request.url}`, label: 'T' }),
    post: (request) => ({ ...request, method: 'POST', payload: 'x=1' }),
};

/**
 * The plan of a page: its own, or the one for all others. A copy, as `addRequests` writes the depth
 * of the page into the request options it is given.
 */
const planOf = (plans, url) => {
    const { pathname, search } = new URL(url);
    return structuredClone(plans?.[pathname + search] ?? plans?.['*'] ?? []);
};
const patterns = (list) => list.map((pattern) => (pattern.re ? new RegExp(pattern.re) : pattern));
const addedRequests = ({ addedRequests: added }) =>
    added.map((request) => [request.uniqueKey, request.wasAlreadyPresent, request.wasAlreadyHandled]);

/** The options of `enqueueLinks`, `addRequests` and `run`. */
function addOptions({ include, exclude, transform, skipLog, ...options } = {}) {
    if (include) options.include = patterns(include);
    if (exclude) options.exclude = patterns(exclude);
    if (transform) options.transformRequestFunction = transforms[transform];
    if (skipLog) {
        options.onSkippedRequest = ({ request, reason }) => {
            trace.push({ t: 'skip-call', url: request.url, reason });
        };
    }
    return options;
}

const steps = {
    push: (ctx, item) => ctx.pushData(item),
    pushTo: (ctx, [dataset, item]) => ctx.pushData(item, dataset),
    page: (ctx) =>
        ctx.pushData({
            url: ctx.request.url,
            loadedUrl: ctx.request.loadedUrl,
            title: ctx.$('title').text(),
            status: ctx.response.status,
            n: ctx.request.retryCount,
        }),
    async set(ctx, [key, value]) {
        await (await ctx.getKeyValueStore()).setValue(key, value);
    },
    async get(ctx, key) {
        trace.push({ t: 'get', v: await (await ctx.getKeyValueStore()).getValue(key) });
    },
    async enqueue(ctx, options) {
        trace.push({ t: 'enqueued', r: addedRequests(await ctx.enqueueLinks(addOptions(options))) });
    },
    async add(ctx, [requests, options]) {
        trace.push({ t: 'added', r: addedRequests(await ctx.addRequests(requests, addOptions(options))) });
    },
    throw(ctx, [kind, message]) {
        throw new errors[kind](message);
    },
    sleep: (ctx, millis) => new Promise((done) => setTimeout(done, millis)),
    async inc(ctx, by) {
        const state = await ctx.useState({ n: 0 });
        state.n += by;
        trace.push({ t: 'state', n: state.n });
    },
    async send(ctx, options) {
        const response = await ctx.sendRequest(options);
        trace.push({ t: 'sent', status: response.status, body: await response.text() });
    },
    skip: (ctx, message) => ctx.skipRequest(message ?? undefined),
    stop: () => crawler.stop(),
    text(ctx, selector) {
        const texts = ctx.$(selector).toArray();
        trace.push({ t: 'text', v: texts.map((element) => ctx.$(element).text()) });
    },
    json: (ctx) => void trace.push({ t: 'json', v: ctx.json ?? null }),
    body: (ctx) => void trace.push({ t: 'body', v: ctx.body.toString(), type: ctx.contentType.type }),
    noRetry(ctx, value) {
        ctx.request.noRetry = value;
    },
    userData(ctx, data) {
        ctx.request.userData = { ...ctx.request.userData, ...data };
    },
};

async function runSteps(ctx, plan) {
    for (const step of plan) {
        const [[name, argument]] = Object.entries(step);
        await steps[name](ctx, argument);
    }
}

const requestHandler = (route) => async (ctx) => {
    const { request } = ctx;
    const visit = (visits[request.uniqueKey] = (visits[request.uniqueKey] ?? 0) + 1);
    const skipped = request.skipNavigation;
    trace.push({
        t: 'handler',
        route,
        url: request.url,
        loadedUrl: skipped ? null : request.loadedUrl,
        key: request.uniqueKey,
        retry: request.retryCount,
        label: request.label ?? null,
        depth: request.crawlDepth,
        method: request.method,
        userData: { ...request.userData },
        status: skipped ? null : ctx.response.status,
        title: skipped ? null : ctx.$('title').text(),
    });
    // An array of plans has one for each visit, of which the last repeats.
    const plan = planOf(scenario.plans, request.url);
    await runSteps(ctx, Array.isArray(plan[0]) ? plan[Math.min(visit, plan.length) - 1] : plan);
};

const errorHandler = (t, plans) => async (ctx, error) => {
    const { url, retryCount, errorMessages, noRetry } = ctx.request;
    trace.push({ t, url, retry: retryCount, error: error.message, errors: errorMessages.length, noRetry });
    await runSteps(ctx, planOf(plans, url));
};

/** One handler, or a router with one for each label; `null` stands for the default one. */
function createHandler() {
    if (!scenario.routes) return requestHandler('handler');
    const router = Router.create();
    for (const label of scenario.routes) {
        if (label === null) router.addDefaultHandler(requestHandler('default'));
        else router.addHandler(label, requestHandler(label));
    }
    return router;
}

const { sessionPool, run: runOptions, ...options } = scenario.options ?? {};
const crawler = new CheerioCrawler({
    maxConcurrency: 1,
    ...options,
    ...(sessionPool ? { sessionPool: new SessionPool(sessionPool) } : {}),
    requestHandler: createHandler(),
    ...(scenario.onError ? { errorHandler: errorHandler('error', scenario.onError) } : {}),
    failedRequestHandler: errorHandler('failed', scenario.onFailed),
    onSkippedRequest: ({ request, reason, message }) => {
        trace.push({ t: 'skip', url: request.url, reason, message: message ?? null });
    },
});

const runs = [];
for (const requests of scenario.runs) {
    try {
        const stats = await crawler.run(requests, addOptions(runOptions));
        runs.push({
            succeeded: stats.requestsSucceeded,
            failed: stats.requestsFailed,
            total: stats.requestsTotal,
            retryHistogram: stats.retryHistogram,
        });
    } catch (error) {
        runs.push({ error: error.message });
    }
}
const { requestsRetries, requestsWithStatusCode } = crawler.statistics.state;
writeSync(1, `\n@@${JSON.stringify({ trace, runs, state: { requestsRetries, requestsWithStatusCode } })}\n`);
process.exit(0);
