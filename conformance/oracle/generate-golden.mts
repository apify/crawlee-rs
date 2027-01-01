// Generates the golden files in ../golden from Crawlee for JS, which serves as the oracle.
//
// Usage (Node 22+):
//   CRAWLEE_JS_DIR=/path/to/crawlee node --experimental-transform-types --no-warnings \
//       conformance/oracle/generate-golden.mts
//
// CRAWLEE_JS_DIR is a checkout of apify/crawlee with dependencies installed (`pnpm install`).
// The Rust tests replay every case; a divergence either is a bug or must be listed in
// conformance/allowed-differences.md with the id of the case.

import { writeFileSync } from 'node:fs';
import { createRequire, register } from 'node:module';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

if (!process.env.CRAWLEE_JS_DIR) {
    throw new Error('Set CRAWLEE_JS_DIR to a checkout of apify/crawlee with dependencies installed.');
}
const root = resolve(process.env.CRAWLEE_JS_DIR);

register(pathToFileURL(join(dirname(fileURLToPath(import.meta.url)), 'ts-resolve.mjs')).href);

const utilsDir = join(root, 'packages', 'utils');
const requireFromUtils = createRequire(join(utilsDir, 'package.json'));
const importDep = async (name: string) => import(pathToFileURL(requireFromUtils.resolve(name)).href);

const { normalizeUrl } = await importDep('@apify/utilities');
const { getDomain } = await importDep('tldts');
const { parseDocument } = await importDep('htmlparser2');
const cheerio = await import(pathToFileURL(join(root, 'node_modules', 'cheerio', 'dist', 'esm', 'slim.js')).href).catch(
    async () => importDep('cheerio/slim'),
);
const urlUtils = await import(pathToFileURL(join(utilsDir, 'src', 'internals', 'url.ts')).href);
const cheerioUtils = await import(pathToFileURL(join(utilsDir, 'src', 'internals', 'cheerio.ts')).href);
const { Request } = await import(pathToFileURL(join(root, 'packages', 'core', 'src', 'request.ts')).href);
const { uniqueKeyToRequestId } = await import(
    pathToFileURL(join(root, 'packages', 'core', 'src', 'memory-storage', 'utils.ts')).href
);
const { RobotsTxtFile } = await import(pathToFileURL(join(utilsDir, 'src', 'internals', 'robots.ts')).href);
const { parseSitemap } = await import(pathToFileURL(join(utilsDir, 'src', 'internals', 'sitemap.ts')).href);
const social = await import(pathToFileURL(join(utilsDir, 'src', 'internals', 'social.ts')).href);
const { parseOpenGraph } = await import(pathToFileURL(join(utilsDir, 'src', 'internals', 'open-graph-parser.ts')).href);
const { extractMicrodata } = await import(pathToFileURL(join(utilsDir, 'src', 'internals', 'extract-microdata.ts')).href);
const { parseRetryAfterHeader } = await import(
    pathToFileURL(join(root, 'packages', 'basic-crawler', 'src', 'internals', 'http.ts')).href
);
const { extractCharsetFromHtmlBytes } = await import(
    pathToFileURL(join(root, 'packages', 'http-crawler', 'src', 'internals', 'utils.ts')).href
);

const { constructGlobObjectsFromGlobs } = await import(
    pathToFileURL(join(root, 'packages', 'basic-crawler', 'src', 'internals', 'enqueue-links', 'shared.ts')).href
);

const goldenDir = join(dirname(fileURLToPath(import.meta.url)), '..', 'golden');
const write = (name: string, cases: unknown[]) => {
    writeFileSync(join(goldenDir, `${name}.json`), `${JSON.stringify(cases, null, 2)}\n`);
    console.log(`${name}.json: ${cases.length} cases`);
};

// --- URL normalization / unique keys ----------------------------------------------------------

const urls = [
    'https://example.com',
    'https://example.com/',
    'HTTP://www.EXAMPLE.com/something/',
    'https://example.com/a/b/',
    'https://example.com/a//',
    'https://example.com/?b=2&a=1',
    'https://example.com/?b=2&a=1&a=0',
    'https://example.com/?utm_source=x&utm_medium=y&id=1',
    'https://example.com/?UTM_source=x',
    'https://example.com/a?q=hello%20world',
    'https://example.com/a?q=hello+world',
    'https://example.com/a?q=a%2Bb',
    'https://example.com/a?flag',
    'https://example.com/a?',
    'https://example.com/a?=value',
    'https://example.com/a?q=%E2%9C%93',
    'https://example.com/a?q=✓&z=ž',
    'https://example.com/a?b=1&B=2&a=3',
    'https://example.com/a?%F0%9F%98%80=1&%EF%BD%81=2',
    'https://example.com/a#frag',
    'https://example.com/a#',
    'https://example.com/a?x=1#frag',
    'https://example.com:443/a',
    'http://example.com:80/a',
    'https://example.com:8443/a',
    'https://user:pass@example.com/a',
    'https://EXAMPLE.com/A/B',
    'https://example.com/a%2fb',
    'https://example.com/a b',
    'https://example.com/ümlaut',
    'https://xn--mnchen-3ya.de/',
    'https://münchen.de/',
    'https://example.com/a/../b/./c',
    'https://[::1]:8080/a/',
    'http://127.0.0.1:3000/x/',
    '  https://example.com/trim  ',
    'https://example.com/a?q=1;2&x=[1]',
    'https://example.com/a?q=%zz',
    'not a url',
    '',
    'ftp://files.example.com/pub/',
    'mailto:someone@example.com',
];

write(
    'normalize_url',
    urls.flatMap((input) =>
        [false, true].map((keepFragment) => ({ input, keepFragment, expected: normalizeUrl(input, keepFragment) })),
    ),
);

const keyCases = [
    { url: 'https://example.com/a/' },
    { url: 'https://example.com/a?b=1&a=2#x' },
    { url: 'https://example.com/a#x', keepUrlFragment: true },
    { url: 'https://example.com/a', method: 'post', payload: '{"q":1}', useExtendedUniqueKey: true },
    { url: 'https://example.com/a', method: 'PUT', payload: 'x=1&y=2', useExtendedUniqueKey: true },
    { url: 'https://example.com/a', method: 'POST', useExtendedUniqueKey: true },
    { url: 'https://example.com/a', method: 'POST', payload: 'ignored without extended key' },
    { url: 'not a url' },
    { url: 'ftp://files.example.com/pub/' },
];
write(
    'unique_key',
    keyCases.map((options) => {
        try {
            const request = new Request(options);
            return { options, uniqueKey: request.uniqueKey, requestId: uniqueKeyToRequestId(request.uniqueKey) };
        } catch (error) {
            return { options, error: (error as Error).message };
        }
    }),
);

// --- Request JSON -------------------------------------------------------------------------------

const requestCases = [
    { url: 'https://example.com/a' },
    { url: 'https://example.com/b', label: 'DETAIL', userData: { page: 2, tags: ['x'] } },
    { url: 'https://example.com/c', crawlDepth: 3, maxRetries: 5, skipNavigation: true, sessionId: 'session_1' },
    { url: 'https://example.com/d', method: 'POST', payload: 'q=1', headers: { 'X-Test': '1' }, noRetry: true },
    { url: 'https://example.com/e', uniqueKey: 'custom-key', enqueueStrategy: 'same-domain' },
];
write(
    'request_json',
    requestCases.map((options) => ({ options, json: JSON.parse(JSON.stringify(new Request(options))) })),
);

// --- Registrable domains and enqueue strategies -------------------------------------------------

const hostnames = [
    'example.com',
    'www.example.com',
    'a.b.c.example.com',
    'example.co.uk',
    'shop.example.co.uk',
    'co.uk',
    'com',
    'foo.github.io',
    'github.io',
    'foo.blogspot.com',
    'something.appspot.com',
    'example.com.',
    'localhost',
    'my.localhost',
    'intranet',
    'server.local',
    'foo.bar.unknowntld',
    '127.0.0.1',
    '[::1]',
    'xn--mnchen-3ya.de',
    'www.xn--mnchen-3ya.de',
    'foo.city.kawasaki.jp',
    'www.ck',
    'foo.www.ck',
    'sub.example.pvt.k12.ma.us',
];
write(
    'registrable_domain',
    hostnames.map((hostname) => ({ hostname, expected: getDomain(hostname, { mixedInputs: false }) })),
);

const origins = ['https://www.example.com/start', 'http://127.0.0.1:8080/', 'https://foo.github.io/'];
const targets = [
    'https://www.example.com/x',
    'http://www.example.com/x',
    'https://example.com/x',
    'https://shop.example.com/x',
    'https://www.example.com:8443/x',
    'https://www.example.com./x',
    'https://example.org/x',
    'http://127.0.0.1:8080/x',
    'http://127.0.0.1:9090/x',
    'https://bar.github.io/x',
    'https://foo.github.io/x',
];
const strategies = ['all', 'same-hostname', 'same-domain', 'same-origin'];
write(
    'enqueue_strategy',
    origins.flatMap((origin) =>
        targets.flatMap((target) =>
            strategies.map((strategy) => ({
                strategy,
                origin,
                target,
                expected: urlUtils.matchesEnqueueStrategy(strategy, new URL(target), new URL(origin)),
            })),
        ),
    ),
);

// --- Link extraction (as CheerioCrawler parses pages) --------------------------------------------

const linkCases: { id: string; html: string; selector?: string; baseUrl: string }[] = [
    { id: 'basic', html: '<a href="/a">A</a><a href="b">B</a><a href="https://other.dev/c">C</a>', baseUrl: 'https://example.com/dir/page' },
    { id: 'entities', html: '<a href="?a=1&amp;b=2">x</a><a href="&#47;slash">y</a><a href="/q?x=1&copy=2">z</a><a href="/e?a&lt;b">w</a>', baseUrl: 'https://example.com/' },
    { id: 'empty-and-missing', html: '<a href="">e</a><a>none</a><a href="   ">spaces</a><a href="#top">frag</a>', baseUrl: 'https://example.com/p' },
    { id: 'base-href', html: '<head><base href="/root/"></head><a href="x">X</a><a href="/abs">abs</a>', baseUrl: 'https://example.com/dir/page' },
    { id: 'base-after-links', html: '<a href="x">X</a><base href="https://cdn.example.com/b/">', baseUrl: 'https://example.com/dir/page' },
    { id: 'two-bases', html: '<base href="/first/"><base href="/second/"><a href="x">X</a>', baseUrl: 'https://example.com/' },
    { id: 'schemes', html: '<a href="mailto:a@b.c">m</a><a href="javascript:void(0)">js</a><a href="tel:+420">t</a><a href="//proto-relative.dev/x">p</a>', baseUrl: 'https://example.com/' },
    { id: 'whitespace', html: '<a href="  /padded  ">p</a><a href="/tab\tinside">t</a><a href="/new\nline">n</a>', baseUrl: 'https://example.com/' },
    { id: 'unicode', html: '<a href="/ümlaut">u</a><a href="https://münchen.de/x">idn</a><a href="/a b">space</a>', baseUrl: 'https://example.com/' },
    { id: 'uppercase-tags', html: '<A HREF="/upper">U</A><a Href="/mixed">M</a>', baseUrl: 'https://example.com/' },
    { id: 'selector-class', html: '<a class="next" href="/2">n</a><a href="/other">o</a><div class="next"><a href="/in-div">d</a></div>', selector: 'a.next', baseUrl: 'https://example.com/' },
    { id: 'selector-descendant', html: '<nav><a href="/nav">n</a></nav><main><a href="/main">m</a></main>', selector: 'nav a', baseUrl: 'https://example.com/' },
    { id: 'selector-attribute', html: '<a href="/a" rel="next">a</a><a href="/b">b</a><link rel="next" href="/link">', selector: '[rel=next]', baseUrl: 'https://example.com/' },
    { id: 'unclosed-quotes', html: '<a href="/ok">ok</a><a href="/broken>broken</a><a href="/after">after</a>', baseUrl: 'https://example.com/' },
    { id: 'nested-anchors', html: '<a href="/outer"><a href="/inner">i</a></a>', baseUrl: 'https://example.com/' },
    { id: 'links-in-script-and-comments', html: '<script>var s = "<a href=\'/in-script\'>x</a>";</script><!-- <a href="/in-comment">c</a> --><a href="/real">r</a>', baseUrl: 'https://example.com/' },
    { id: 'template-and-noscript', html: '<template><a href="/in-template">t</a></template><noscript><a href="/in-noscript">n</a></noscript>', baseUrl: 'https://example.com/' },
    { id: 'raw-text-elements', html: '<iframe><a href="/if"></iframe><noembed><a href="/ne"></noembed><a href="/ok">', baseUrl: 'https://example.com/' },
    { id: 'frameset-then-script', html: '<frameset><frame src="/f"></frameset><script>var a = 1;</script><noframes><a href="/nf"></noframes><a href="/after">', baseUrl: 'https://example.com/' },
    { id: 'style-in-select', html: '<select><style>.x{}</style><option>1</option></select><a href="/after">', baseUrl: 'https://example.com/' },
    { id: 'svg-links', html: '<svg><a href="/svg-href">s</a><a xlink:href="/svg-xlink">x</a></svg>', baseUrl: 'https://example.com/' },
];
write(
    'extract_links',
    linkCases.map(({ id, html, selector = 'a', baseUrl }) => {
        const $ = cheerio.load(parseDocument(html, { decodeEntities: true }));
        return { id, html, selector, baseUrl, expected: cheerioUtils.extractUrlsFromCheerio($, selector, baseUrl) };
    }),
);

// --- Charset prescan ----------------------------------------------------------------------------

const charsetCases = [
    '<meta charset="utf-8">',
    '<meta charset=windows-1250>',
    "<meta charset='ISO-8859-2'>",
    '<META HTTP-EQUIV="Content-Type" CONTENT="text/html; charset=Shift_JIS">',
    '<meta name="x" content="y"><meta charset="koi8-r">',
    '<html><head><title>no charset</title>',
    `${' '.repeat(1020)}<meta charset="late">`,
];
write(
    'charset_prescan',
    charsetCases.map((html) => ({ html, expected: extractCharsetFromHtmlBytes(Buffer.from(html, 'latin1')) ?? null })),
);

// --- JSON as stored in key-value stores (JSON.stringify(value, null, 2)) ------------------------

const jsonCases = [
    { a: 1, b: 'text', c: [1, 2, { d: null }], e: {}, f: [] },
    { unicode: 'Žluťoučký kůň ✓ 😀', escapes: 'quote " backslash \\ newline \n tab \t slash /', control: '\u0001' },
    { integer: 42, negative: -7, float: 0.1, exp: 1e21, small: 1e-7, big: 12345678901234567890, float_int: 1.0 },
    { nested: { deeper: { deepest: [true, false] } } },
    ['top', 'level', 'array'],
];
write(
    'kvs_json',
    jsonCases.map((value) => ({ value, text: JSON.stringify(value, null, 2) })),
);

// --- robots.txt (robots-parser, through RobotsTxtFile) -----------------------------------------

const robotsFiles = [
    {
        id: 'groups',
        content: [
            'User-agent: *',
            'Disallow: /private/',
            'Allow: /private/public',
            'Disallow: /*.pdf$',
            'Disallow: /search?',
            'Crawl-delay: 2',
            '',
            'User-agent: GoodBot',
            'User-agent: other-bot/2.0',
            'Disallow:',
            'Crawl-delay: 0.5',
            '',
            'User-agent: BadBot',
            'Disallow: /',
            '',
            'Sitemap: https://example.com/sitemap.xml',
            'Sitemap: https://other.com/sitemap.xml',
            'Sitemap: https://sub.example.com/s.xml',
        ].join('\n'),
    },
    {
        id: 'ties-and-encoding',
        content: 'user-agent: *\r\ndisallow: /page\r\nallow: /page\r\nDisallow: /caf\u00e9\rDisallow: /a%2fb # comment\nDisallow: /x*y$\nAllow: /*.html$',
    },
    { id: 'no-rules', content: '# nothing here\nSitemap:\nfoo bar\nUser-agent: *\nCrawl-delay: soon' },
    { id: 'wildcard-only', content: 'User-agent: *\nDisallow: *\nAllow: /$' },
    // robots-parser 3.1: only rules end a group; a user-agent line without rules still makes one
    {
        id: 'grouping',
        content: [
            'User-agent: GoodBot',
            'Crawl-delay: 1',
            'Sitemap: https://example.com/s.xml',
            'User-agent: BadBot',
            'Disallow: /private/',
            'Unknown: x',
            'User-agent: other-bot',
            'Crawl-delay: 3',
            'Allow: /private/x',
            'User-agent: *',
            'Disallow: /',
            'User-agent: unknown',
        ].join('\n'),
    },
    // Product tokens: letters, `_` and `-` only, so `bot1` is `bot`; `*` and a leading BOM
    { id: 'product-tokens', content: '\uFEFFUser-agent: other-bot2\nDisallow: /search\nUser-agent: 123\nDisallow: /\nUser-agent: *x\nDisallow: /page' },
    // Escapes: unreserved ones are decoded, specials are encoded, /robots.txt is always allowed
    {
        id: 'escapes',
        content: 'User-agent: *\nDisallow: /~user\nDisallow: /a[b\nDisallow: /a b\nDisallow: /q%3fx\nDisallow: /robots\nDisallow: /%7Bc%7d',
    },
    // robots-parser 3.1.3: names without a product token match only themselves, a group repeated or shared
    {
        id: 'names-without-a-token',
        urls: ['/private/x', '/page', '/search', '/q', '/xzzy'],
        agents: ['*', 'GoodBot', ' GoodBot (x)', '360spider/2', '123bot', '*bot', '/'],
        content: [
            'User-agent: 360Spider/1.0',
            'User-agent: GoodBot',
            'User-agent: GoodBot',
            'Crawl-delay: 1',
            'Crawl-delay: 4',
            'Disallow: /private/',
            'Disallow: /page',
            'User-agent: *bot extra',
            'Disallow: /search',
            'User-agent: GoodBot',
            'Disallow: /q',
            'User-agent: *',
            'Disallow: /xzzy',
        ].join('\n'),
    },
    // robots-parser 3.1.3: a `*` or `$` of a URL is literal, `'` is encoded and an empty query kept
    {
        id: 'literal-specials',
        urls: [
            ...['/page', '/search', '/search?', '/search?#x', '/search?q', "/it's", '/it%27s', "/?it's"],
            ...['/star*', '/star%2a', '/star', '/cash$', '/cash', '/a$b', '/a%24b', '/a'],
        ],
        agents: ['*'],
        content: "User-agent: *\nDisallow: /*?$\nDisallow: /it's\nDisallow: /star%2A\nDisallow: /cash%24\nDisallow: /a$b\nDisallow: /p*$",
    },
];
const robotsUrls = [
    'https://example.com/',
    'https://example.com/private/x',
    'https://example.com/private/public/x',
    'https://example.com/a/b.pdf',
    'https://example.com/a/b.pdf?x=1',
    'https://example.com/search?q=1',
    'https://example.com/search',
    'https://example.com/page',
    'https://example.com/caf%C3%A9',
    'https://example.com/café',
    'https://example.com/a%2Fb',
    'https://example.com/a%2fb',
    'https://example.com/xzzy',
    'https://example.com/xzzy/',
    'https://example.com/index.html',
    'http://example.com/private/x',
    'https://example.com:8443/private/x',
    'https://other.com/private/x',
    'https://example.com/robots.txt',
    'https://example.com/robots.txt?x',
    'https://example.com/~user',
    'https://example.com/%7Euser',
    'https://example.com/%7euser/x',
    'https://example.com/a[b',
    'https://example.com/a%5Bb',
    'https://example.com/a%20b',
    'https://example.com/q%3Fx',
    'https://example.com/q?x',
    'https://example.com/{c}',
    'https://example.com/search?',
];
const userAgents = ['*', 'GoodBot', 'goodbot/1.0', 'other-bot', 'other-bot2', 'BadBot', 'Unknown', 'bot1', ''];
write(
    'robots_txt',
    robotsFiles.map(({ id, content, urls, agents = userAgents }) => {
        const checked = urls?.map((path) => `https://example.com${path}`) ?? robotsUrls;
        const robots = RobotsTxtFile.from('https://example.com/robots.txt', content);
        return {
            id,
            content,
            sitemaps: robots.getSitemaps(),
            crawlDelay: Object.fromEntries(agents.map((ua) => [ua, robots.getCrawlDelay(ua) ?? null])),
            allowed: checked.flatMap((url) => agents.map((ua) => ({ url, ua, allowed: robots.isAllowed(url, ua) }))),
        };
    }),
);

// --- Sitemap XML parsing ----------------------------------------------------------------------

const sitemapCases = [
    {
        id: 'urlset',
        content: `<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url><loc> https://example.com/a?x=1&amp;y=2 </loc><lastmod>2024-05-01</lastmod><changefreq>daily</changefreq><priority>0.8</priority></url>
  <url><loc><![CDATA[https://example.com/b]]></loc><changefreq>sometimes</changefreq><priority>high</priority></url>
  <url><loc>https://example.com/c</loc><lastmod>2024-05-01T10:20:30+02:00</lastmod><lastmod>not a date</lastmod></url>
  <url><loc>https://example.com/d</loc><lastmod>2024-05-01T10:20Z</lastmod><priority>1</priority></url>
  <url><lastmod>2024-01-01</lastmod></url>
  <url><loc>https://example.com/&#233;t&#xE9;</loc></url>
</urlset>`,
    },
    {
        id: 'sitemapindex',
        content: `<sitemapindex><sitemap><loc>https://example.com/s1.xml</loc><lastmod>2024-01-01</lastmod></sitemap>
<sitemap><loc>https://example.com/s2.xml.gz</loc></sitemap></sitemapindex>`,
    },
    { id: 'no-root', content: '<foo><url><loc>https://example.com/x</loc></url></foo>' },
];
const sitemapItems = async (content: string) => {
    const items = [];
    for await (const item of parseSitemap([{ type: 'raw', content }], undefined, { emitNestedSitemaps: true, maxDepth: 0 })) {
        items.push(
            item.originSitemapUrl === null
                ? { sitemap: item.loc }
                : {
                      loc: item.loc,
                      lastmod: item.lastmod?.toISOString() ?? null,
                      changefreq: item.changefreq ?? null,
                      priority: item.priority === undefined || Number.isNaN(item.priority) ? null : item.priority,
                  },
        );
    }
    return items;
};
write(
    'sitemap_xml',
    await Promise.all(sitemapCases.map(async ({ id, content }) => ({ id, content, items: await sitemapItems(content) }))),
);

// --- Retry-After ------------------------------------------------------------------------------

const retryAfterValues = ['', '0', '5', ' 120 ', '-1', '1.5', 'abc', 'Wed, 21 Oct 2015 07:28:00 GMT'];
write(
    'retry_after',
    retryAfterValues.map((value) => ({ value, millis: parseRetryAfterHeader(value) })),
);

// --- include / exclude globs (minimatch with nocase, as enqueueLinks builds them) --------------

const globPatterns = [
    'https://example.com/*',
    'https://example.com/**',
    'http{s,}://example.com/**',
    'https://example.com/**/*.pdf',
    '**/*.pdf',
    'https://example.com/*.{jpg,png}',
    'https://example.com/page-{1..3}',
    'https://example.com/page-{01..03}',
    'https://example.com/{a..c}/x',
    'https://example.com/{a,b{1,2}}/x',
    '!https://example.com/private/**',
    'https://example.com/@(cats|dogs)/*',
    'https://example.com/+(a)',
    'https://example.com/*(a|b)x',
    'https://example.com/?(x)y',
    'https://example.com/!(admin)/**',
    'https://example.com/[a-c]*',
    'https://example.com/[!a-c]*',
    'https://example.com/[[:digit:]]*',
    'https://example.com/file?.html',
    '#https://example.com/**',
    'https://EXAMPLE.com/**',
    'https://example.com/a\\*b',
    'https://example.com/**/.hidden',
    'https://example.com/*/x',
    'https://example.com/a/**/b',
    'https://example.com/?q=*',
    '*://example.com/**',
    'https://*.example.com/**',
    'https://example.com/**/',
    'https://example.com/.*',
    'https://example.com/.h*',
    'https://example.com/*hidden',
    'https://example.com/!(x)',
    'https://example.com/?(.)hidden',
    'https://example.com/a/../*',
    'https://example.com/É*',
    '',
    '   ',
];
const globUrls = [
    'https://example.com',
    'https://example.com/',
    'https://example.com/a',
    'https://example.com/a/',
    'https://example.com/a/b',
    'https://example.com/a/b/c/b',
    'https://example.com/.hidden',
    'https://example.com/a/.hidden',
    'https://example.com/a/.hidden/c',
    'https://example.com/file.pdf',
    'https://example.com/docs/file.pdf',
    'https://example.com/x.jpg',
    'https://example.com/x.gif',
    'http://example.com/a',
    'https://EXAMPLE.COM/A',
    'https://example.com/page-1',
    'https://example.com/page-4',
    'https://example.com/page-01',
    'https://example.com/b/x',
    'https://example.com/b1/x',
    'https://example.com/d/x',
    'https://example.com/private/x',
    'https://example.com/cats/1',
    'https://example.com/birds/1',
    'https://example.com/aa',
    'https://example.com/x',
    'https://example.com/abx',
    'https://example.com/y',
    'https://example.com/xy',
    'https://example.com/admin/x',
    'https://example.com/user/x',
    'https://example.com/1abc',
    'https://example.com/dz',
    'https://example.com/file1.html',
    'https://example.com/a*b',
    'https://example.com/a-b',
    'https://example.com/?q=1',
    'https://shop.example.com/x',
    'ftp://example.com/x',
    'https://example.com/./a',
    'https://example.com/../a',
    'https://example.com/a/..',
    'https://example.com/.',
    'https://example.com/éclair',
];
write(
    'url_glob',
    globPatterns.flatMap((glob) => {
        const [object] = constructGlobObjectsFromGlobs([glob]);
        // An empty glob is dropped, not matched.
        if (!object) return [{ glob, url: null, expected: null }];
        return globUrls.map((url) => ({ glob, url, expected: object.match(url) }));
    }),
);

// --- htmlToText ---------------------------------------------------------------------------------

const textCases: { id: string; html: string }[] = [
    { id: 'empty', html: '' },
    { id: 'plain', html: 'Just text' },
    { id: 'blocks', html: '<html><body><h1>Title</h1><p>First   paragraph\nwith  spaces.</p><div>Div<span> inline </span>text</div></body></html>' },
    { id: 'no-body', html: '<title>The title</title><p>Paragraph</p>' },
    { id: 'head-and-body', html: '<html><head><title>Hidden</title></head><body>Shown</body></html>' },
    { id: 'line-breaks', html: '<body>a<br>b<br/>c</body>' },
    { id: 'table', html: '<body><table><tr><th>H1</th><th>H2</th></tr><tr><td>A</td><td>B</td></tr></table></body>' },
    { id: 'pre', html: '<body><pre>\n  keep   this\n    indent</pre><p>after</p></body>' },
    { id: 'pre-nested', html: '<body><pre><code>  x  =  1\n  y</code></pre></body>' },
    { id: 'skipped', html: '<body><script>var a = 1;</script><style>p{}</style><noscript>ns</noscript><template>t</template><svg><text>s</text></svg><iframe>i</iframe>visible</body>' },
    { id: 'comments', html: '<body>a<!-- comment -->b</body>' },
    { id: 'entities', html: '<body>Tom&nbsp;&amp;&nbsp;Jerry &lt;3 &copy;</body>' },
    { id: 'lists', html: '<body><ul><li>One</li><li>Two <b>bold</b></li></ul><ol><li>x</li></ol></body>' },
    { id: 'inline-whitespace', html: '<body> <span>a</span> <span>b</span>  <em> c </em></body>' },
    { id: 'nested-blocks', html: '<body><div><div><p>deep</p></div></div><section><article>x</article></section></body>' },
    { id: 'uppercase', html: '<BODY><P>Upper</P><BR>case<TABLE><TR><TD>c</TD></TR></TABLE></BODY>' },
    { id: 'unicode-spaces', html: '<body>a  b　c</body>' },
];
write(
    'html_to_text',
    await Promise.all(textCases.map(async ({ id, html }) => ({ id, html, expected: await cheerioUtils.htmlToText(html) }))),
);

// --- social -------------------------------------------------------------------------------------

const socialTexts = [
    'Contact us at info@example.com or SALES@Example.co.uk.',
    'Weird but valid: "john..doe"@example.com, a+b@sub.example.org, x@[192.168.0.1]',
    'Not emails: @example.com, a@b, a@.com, a..b@example.com',
    'Call +420 775 123 456, (303) 494-2320 or 1 (413) 555-2378.',
    'Phones: 775123456, 413-577-1234-564, 413.577.1234, 00420775123456, 123 4567',
    '(51) 5667-9987 or (19)94138-9398 or 1(262) 955-95-79 or 1(262)955.95.79 or (29) 5674-24332 or (303) 494-2320',
    'Not phones: 2018-11-10, 12-34, 1.5, 123',
    'Mixed 6HTeva@example.com text',
];
const socialUrls = [
    ['mailto:a@b.com', 'mailto:a@b.com,c%40d.com?subject=x', 'MAILTO:%zz@e.com', 'mailto:', 'https://x.com', ''],
    ['tel:+420775123456', 'tel://+1-555-123-4567;ext=89', 'phone:/123-456-7890', 'callto:123', 'TELEPHONE:(303) 494-2320', 'tel:%2B420%20775'],
];
const profileTexts = [
    'https://www.linkedin.com/in/alan-turing/detail/recent-activity/ http://linkedin.com/company/apify blahttps://linkedin.com/in/xx',
    'https://twitter.com/apify x.com/@elon https://x.com/home https://x.com/home/ help.x.com/abc https://twitter.com/compose/post',
    'https://www.instagram.com/old_prague/ instagr.am/test.user https://instagram.com/explore/x',
    'https://www.facebook.com/apifytech fb.com/profile.php?id=12345 https://facebook.com/pages/Some-Page/123 https://facebook.com/groups/x facebook.com/abc',
    'https://www.youtube.com/watch?v=dQw4w9WgXcQ https://youtu.be/abc123 youtube.com/@apify https://m.youtube.com/channel/UCxyz',
    'https://www.tiktok.com/@user.name/video/1234567 tiktok.com/embed/12345 https://m.tiktok.com/v/987',
    'https://pinterest.com/user/board/ https://www.pinterest.co.uk/pin/123456 cz.pinterest.com/someone',
    'https://discord.gg/invite123 discord.com/channels/123/456 https://ptb.discordapp.com/invite/abc',
];
const handlesHtml = [
    '<html><body><a href="mailto:boss@example.com">Mail</a><p>Write to eva@example.com</p><div>6HT<a>eva2@example.com</a></div><a href="tel:+420775123456">Call</a><p>Or 775 123 456 789</p></body></html>',
    '<body><p>Line one<br>phone 775123456<br>and more</p><a href="https://twitter.com/apify">t</a><a href="https://www.linkedin.com/in/alan-turing/">l</a></body>',
    '<body><script>var e = "hidden@example.com";</script><a HREF="mailto:upper@example.com">x</a><A href="mailto:upper2@example.com">y</A><p>Tom&amp;Jerry jerry@example.com&nbsp;</p></body>',
    '<p>no body tag a@example.com</p><p>b@example.com</p>b@example.com',
    'plain c@example.com',
];
write('social', [
    ...socialTexts.map((text, i) => ({ id: `text-${i}`, kind: 'text', input: text, emails: social.emailsFromText(text), phones: social.phonesFromText(text) })),
    { id: 'email-urls', kind: 'emailUrls', input: socialUrls[0], expected: social.emailsFromUrls(socialUrls[0]) },
    { id: 'phone-urls', kind: 'phoneUrls', input: socialUrls[1], expected: social.phonesFromUrls(socialUrls[1]) },
    ...profileTexts.map((text, i) => ({
        id: `profiles-${i}`,
        kind: 'profiles',
        input: text,
        expected: Object.fromEntries(
            ['LINKEDIN', 'TWITTER', 'INSTAGRAM', 'FACEBOOK', 'YOUTUBE', 'TIKTOK', 'PINTEREST', 'DISCORD'].map((name) => [
                name,
                text.match(social[`${name}_REGEX_GLOBAL`]) || [],
            ]),
        ),
    })),
    ...(await Promise.all(
        handlesHtml.map(async (html, i) => {
            const data: Record<string, unknown> = {};
            const handles = await social.parseHandlesFromHtml(html, data);
            return { id: `handles-${i}`, kind: 'handles', input: html, expected: handles, text: data.text };
        }),
    )),
]);

// --- parseOpenGraph -----------------------------------------------------------------------------

const ogCases = [
    { id: 'basic', html: '<head><meta property="og:title" content="Title"><meta property="og:type" content="website"><meta property="og:url" content="https://example.com/"><meta property="og:site_name" content="Site"></head>' },
    { id: 'image-children', html: '<meta property="og:image" content="https://example.com/a.png"><meta property="og:image:width" content="100"><meta property="og:image:height" content="50"><meta property="og:image:alt" content="Alt">' },
    { id: 'image-children-only', html: '<meta property="og:image:url" content="https://example.com/a.png"><meta property="og:image:secure_url" content="https://example.com/b.png">' },
    { id: 'repeated', html: '<meta property="video:actor" content="A"><meta property="video:actor" content="B"><meta property="video:actor:role" content="Lead"><meta property="video:tag" content="t1"><meta property="video:tag" content="t2">' },
    { id: 'empty-and-missing', html: '<meta property="og:title" content=""><meta property="og:description"><meta property="og:type" content="article"><meta property="article:author" content="Me">' },
    { id: 'locale', html: '<meta property="og:locale" content="en_US"><meta property="og:locale:alternate" content="cs_CZ"><meta property="og:locale:alternate" content="de_DE">' },
    { id: 'in-body', html: '<body><meta property="og:title" content="In body"><meta name="og:description" content="by name"></body>' },
    { id: 'music-profile-book', html: '<meta property="music:song" content="s"><meta property="music:song:disc" content="1"><meta property="profile:first_name" content="Ada"><meta property="book:isbn" content="123">' },
    { id: 'none', html: '<p>nothing</p>' },
];
write(
    'open_graph',
    await Promise.all(ogCases.map(async ({ id, html }) => ({ id, html, expected: await parseOpenGraph(html) }))),
);

// --- extractMicrodata ---------------------------------------------------------------------------

const microdataCases = [
    { id: 'basic', html: '<div itemscope itemtype="https://schema.org/Person"><span itemprop="name">  Jane   Doe </span><a itemprop="url" href="/jane">site</a><img itemprop="image" src="jane.jpg"></div>' },
    { id: 'nested', html: '<div itemscope itemtype="https://schema.org/Movie" itemid="  urn:x  "><h1 itemprop="name">Avatar</h1><div itemprop="director" itemscope itemtype="https://schema.org/Person"><span itemprop="name">James</span></div></div>' },
    { id: 'repeated-and-multiple-names', html: '<div itemscope><span itemprop="genre">A</span><span itemprop="genre">B</span><span itemprop="genre">C</span><span itemprop="a b a">both</span></div>' },
    { id: 'value-attributes', html: '<div itemscope><meta itemprop="m" content="meta"><link itemprop="l" href="/link"><time itemprop="t1" datetime="2020-01-01">Jan</time><time itemprop="t2"> Feb  1 </time><data itemprop="d" value="42">x</data><meter itemprop="me" value="0.5"></meter><object itemprop="o" data="o.swf"></object><audio itemprop="au" src="a.mp3"></audio><meta itemprop="empty"></div>' },
    { id: 'itemref', html: '<div itemscope itemref="ref2 ref1"><span itemprop="own">o</span></div><p id="ref1" itemprop="first">one</p><div id="ref2"><span itemprop="second">two</span></div>' },
    { id: 'itemref-before', html: '<p id="early" itemprop="early">e</p><div itemscope itemref="early"><span itemprop="late">l</span></div>' },
    { id: 'itemref-cycle', html: '<div id="a" itemscope itemref="b"><span itemprop="x">x</span></div><div id="b" itemprop="loop" itemscope itemref="a"></div>' },
    { id: 'multiple-types', html: '<div itemscope itemtype="https://schema.org/A https://schema.org/B https://schema.org/A"></div><div itemscope itemtype=""></div>' },
    { id: 'template', html: '<template><div itemscope><span itemprop="x">t</span></div></template><div itemscope><template><span itemprop="y">in template</span></template><span itemprop="z">z</span></div>' },
    { id: 'none', html: '<p itemprop="orphan">x</p>' },
];
write(
    'microdata',
    await Promise.all(microdataCases.map(async ({ id, html }) => ({ id, html, expected: await extractMicrodata(html) }))),
);


// --- Selectors and traversal (cheerio) ----------------------------------------------------------

const domHtml = `<html><head><title id="t">T</title></head><body id="body">
<div id="fruits" class="list">
  <h2 id="h">Fruits</h2>
  <ul id="ul">
    <li id="apple" class="fruit red">Apple pie</li>
    <li id="orange" class="fruit">Orange juice</li>
    <li id="pear" class="fruit green">Pear</li>
    <li id="empty"></li>
  </ul>
  <p id="note">Fresh <b id="bold">APPLES</b> daily</p>
</div>
<form id="form">
  <input id="i-text" type="text"><input id="i-empty-type" type=""><input id="i-none">
  <input id="i-check" type="checkbox" checked><input id="i-radio" type="radio">
  <input id="i-dis" type="text" disabled><button id="btn">Go</button><input id="i-btn" type="button">
  <select id="sel"><option id="o1">One</option><option id="o2" selected>Two</option></select>
  <select id="sel2"><option id="o3">Three</option><option id="o4">Four</option></select>
  <textarea id="ta" required></textarea>
  <fieldset id="fs" disabled><legend id="lg"><input id="i-in-legend"></legend><input id="i-in-fs"></fieldset>
</form>
<a id="link" href="/x">x</a><a id="anchor">no href</a>
</body></html>`;

const domCases: { id: string; selector: string; ops?: [string, string | number | null][] }[] = [
    { id: 'contains', selector: 'li:contains("Apple")' },
    { id: 'contains-unquoted', selector: 'li:contains(juice)' },
    { id: 'contains-case', selector: ':contains("apples")' },
    { id: 'icontains', selector: 'p:icontains("apples")' },
    { id: 'contains-nested', selector: 'div:contains("Pear") > h2' },
    { id: 'header', selector: ':header' },
    { id: 'input', selector: ':input' },
    { id: 'text', selector: ':text' },
    { id: 'button', selector: ':button' },
    { id: 'checkbox-radio', selector: ':checkbox, :radio' },
    { id: 'checked', selector: ':checked' },
    { id: 'selected', selector: 'option:selected' },
    { id: 'disabled', selector: ':disabled' },
    { id: 'enabled', selector: 'input:enabled' },
    { id: 'required-optional', selector: 'textarea:required, select:optional' },
    { id: 'parent-pseudo', selector: 'li:parent' },
    { id: 'link', selector: 'a:link' },
    { id: 'any-link', selector: ':any-link' },
    { id: 'hover', selector: 'a:hover' },
    { id: 'has', selector: 'div:has(b)' },
    { id: 'find', selector: '#fruits', ops: [['find', 'li']] },
    { id: 'find-nested', selector: 'div, ul', ops: [['find', 'li.fruit']] },
    { id: 'filter', selector: 'li', ops: [['filter', '.fruit:not(.red)']] },
    { id: 'not', selector: 'li', ops: [['not', '.fruit']] },
    { id: 'is', selector: 'li', ops: [['is', '.green']] },
    { id: 'is-not', selector: 'li', ops: [['is', 'p']] },
    { id: 'has-method', selector: 'div, p, ul', ops: [['has', 'b']] },
    { id: 'parent', selector: 'li', ops: [['parent', null]] },
    { id: 'parent-filtered', selector: 'li, b', ops: [['parent', 'p']] },
    { id: 'parents-one', selector: '#bold', ops: [['parents', null]] },
    { id: 'parents-many', selector: '#bold, #pear', ops: [['parents', null]] },
    { id: 'parents-filtered', selector: '#bold, #pear', ops: [['parents', 'div, ul']] },
    { id: 'closest', selector: 'li, b', ops: [['closest', 'ul, p']] },
    { id: 'closest-self', selector: '#pear', ops: [['closest', 'li']] },
    { id: 'children', selector: '#fruits, #ul', ops: [['children', null]] },
    { id: 'children-filtered', selector: '#ul', ops: [['children', '.fruit']] },
    { id: 'siblings', selector: '#orange', ops: [['siblings', null]] },
    { id: 'siblings-many', selector: '#orange, #pear', ops: [['siblings', null]] },
    { id: 'next', selector: 'li', ops: [['next', null]] },
    { id: 'next-filtered', selector: 'li', ops: [['next', '.green']] },
    { id: 'prev', selector: '#pear, #apple', ops: [['prev', null]] },
    { id: 'next-all', selector: '#apple, #orange', ops: [['nextAll', null]] },
    { id: 'prev-all', selector: '#empty', ops: [['prevAll', null]] },
    { id: 'prev-all-many', selector: '#empty, #pear', ops: [['prevAll', '.fruit']] },
    { id: 'eq', selector: 'li', ops: [['eq', 1]] },
    { id: 'eq-negative', selector: 'li', ops: [['eq', -1]] },
    { id: 'eq-out-of-range', selector: 'li', ops: [['eq', 9]] },
    { id: 'first-last', selector: 'li', ops: [['last', null]] },
    { id: 'chain', selector: '#bold', ops: [['closest', 'div'], ['find', 'li'], ['filter', ':contains("e")'], ['first', null]] },
    // cheerio-select's positional pseudo-classes
    { id: 'pos-first', selector: 'li:first' },
    { id: 'pos-last', selector: 'li:last' },
    { id: 'pos-eq', selector: 'li:eq(1)' },
    { id: 'pos-eq-negative', selector: 'li:eq(-1)' },
    { id: 'pos-nth', selector: 'li:nth(2)' },
    { id: 'pos-eq-out-of-range', selector: 'li:eq(7)' },
    { id: 'pos-gt', selector: 'li:gt(1)' },
    { id: 'pos-lt', selector: 'li:lt(2)' },
    { id: 'pos-even', selector: 'li:even' },
    { id: 'pos-odd', selector: 'li:odd' },
    { id: 'pos-alone', selector: ':first' },
    { id: 'pos-then-descendant', selector: 'div:first li' },
    { id: 'pos-then-child', selector: 'ul:first > li:last' },
    { id: 'pos-mid-compound', selector: 'li:first.fruit' },
    { id: 'pos-mid-compound-filtering', selector: 'li:gt(0).green' },
    { id: 'pos-then-siblings', selector: 'li:first ~ li' },
    { id: 'pos-then-adjacent', selector: 'li:first + li' },
    { id: 'pos-group', selector: 'li:last, h2, input:first' },
    { id: 'pos-after-combinator', selector: '#ul > :last' },
    { id: 'pos-chained', selector: 'li:gt(0):lt(2)' },
    { id: 'pos-across-parents', selector: 'option:odd' },
    { id: 'pos-filter-even', selector: 'li', ops: [['filter', ':even']] },
    { id: 'pos-filter-compound', selector: 'li, b', ops: [['filter', 'li:gt(1)']] },
    { id: 'pos-find', selector: '#fruits, #form', ops: [['find', 'input:last, li:first']] },
    { id: 'pos-is', selector: 'li', ops: [['is', ':last']] },
    { id: 'pos-not', selector: 'li', ops: [['not', ':odd']] },
];
const $dom = cheerio.load(parseDocument(domHtml, { decodeEntities: true }));
write(
    'dom_traversal',
    domCases.map(({ id, selector, ops = [] }) => {
        let current: any = $dom(selector);
        for (const [op, arg] of ops) {
            current = arg === null ? current[op]() : current[op](arg);
        }
        const expected =
            typeof current === 'boolean' ? current : current.toArray().map((el: any) => $dom(el).attr('id') ?? el.tagName);
        return { id, html: domHtml, selector, ops, expected };
    }),
);
