// The written scenarios: a small site, and what the crawler does with it.
//
// - `pages`: see `fixture-server.mjs`. `{{B}}` and `{{L}}` are its two hosts.
// - `options`: of the crawler, and `run` of its `run()`.
// - `runs`: the requests of each run.
// - `routes`: the labels of the router, `null` for its default handler. No router without it.
// - `plans`: the steps of the request handler for a path, or for the others (`*`); an array of plans
//   has one for each visit. `onError` and `onFailed` are those of the error handlers. The steps are
//   defined in `crawl.mjs` and in `crates/crawlee/examples/crawl_scenario.rs`.
// - `unordered`: the order of the requests is left to chance.
// - `ignoreSessions`: the saved session pool is not compared. For scenarios with a refused
//   connection, which retires the session in Rust only (see `allowed-differences.md`).

const html = (title, links = [], extra = '') =>
    `<html><head><title>${title}</title></head><body>${links.map((l) => `<a href="${l}">${l}</a>`).join('\n')}${extra}</body></html>`;
const pg = (t, l, x) => ({ body: html(t, l, x) });
const leaf = pg('leaf');
const many = Object.fromEntries(
    Array.from({ length: 12 }, (_, i) => [`/m${i}`, pg('m' + i, [`/m${i + 1}`, `/m${i + 2}`])]),
);
const start = (x = '/') => [['{{B}}' + x]];
export const scenarios = {
    links: {
        ignoreSessions: true,
        pages: {
            '/': pg('root', [
                '/a',
                'b?x=1&amp;y=2',
                '/a#frag',
                './c/../c',
                '{{L}}/other',
                'mailto:x@y.z',
                '/a',
                '//127.0.0.1/q',
                'https://example.com/x',
                '?q=1',
                '#top',
                ' /sp ace ',
                '/A',
                'javascript:void(0)',
                '/utm?utm_source=x&b=2&a=1',
                '',
            ]),
            '/a': pg('a', ['/', '/deep/er']),
            '/b?x=1&y=2': leaf,
            '/c': leaf,
            '/A': leaf,
            '/?q=1': leaf,
            '/utm': leaf,
            '/deep/er': pg('d', ['../up', 'side']),
            '/up': leaf,
            '/deep/side': leaf,
        },
        plans: { '*': [{ page: 1 }, { enqueue: { skipLog: 1 } }] },
        runs: start(),
    },
    strategyAll: {
        pages: { '/': pg('r', ['/a', '{{L}}/b', '{{L}}/c']), '/a': leaf, '/b': leaf, '/c': leaf },
        plans: { '/': [{ enqueue: { strategy: 'all' } }], '*': [{ page: 1 }] },
        runs: start(),
    },
    strategyOrigin: {
        pages: { '/': pg('r', ['/a', '{{L}}/b', 'https://127.0.0.1/c']), '/a': leaf },
        plans: { '/': [{ enqueue: { strategy: 'same-origin', skipLog: 1 } }] },
        runs: start(),
    },
    strategyDomain: {
        ignoreSessions: true,
        pages: { '/': pg('r', ['/a', '{{L}}/b', 'https://127.0.0.1/c']), '/a': leaf },
        plans: { '/': [{ enqueue: { strategy: 'same-domain', skipLog: 1 } }] },
        options: { maxRequestRetries: 0 },
        runs: start(),
    },
    base: {
        pages: { '/x/': pg('r', ['a', '../b'], '<base href="/z/">'), '/z/a': leaf, '/b': leaf },
        plans: { '/x/': [{ enqueue: {} }], '*': [{ page: 1 }] },
        runs: start('/x/'),
    },
    globs: {
        pages: { '/': pg('r', ['/p/1', '/p/2', '/q/b', '/p/b/3', '/x.html']), '*': leaf },
        plans: {
            '/': [
                {
                    enqueue: {
                        include: ['{{B}}/p/**', { re: 'html$' }],
                        exclude: ['**/2'],
                        label: 'L',
                        userData: { a: 1 },
                        skipLog: 1,
                    },
                },
            ],
        },
        runs: start(),
    },
    enqueueLimit: {
        pages: { '/': pg('r', ['/1', '/1', '/2', '/3', '/4']) },
        plans: { '/': [{ enqueue: { limit: 2, skipLog: 1 } }, { enqueue: { limit: 2, skipLog: 1 } }] },
        runs: start(),
    },
    forefront: {
        pages: { '/': pg('r', ['/1', '/2', '/3']), '/1': pg('1', ['/4', '/5']) },
        plans: { '/': [{ enqueue: {} }], '/1': [{ enqueue: { forefront: true } }] },
        runs: start(),
    },
    transforms: {
        pages: { '/': pg('r', ['/a', '/b', '/c']) },
        plans: {
            '/': [
                { enqueue: { transform: 'skipB', skipLog: 1 } },
                { enqueue: { transform: 'key' } },
                { enqueue: { transform: 'unchanged', selector: 'a[href="/c"]' } },
                { add: [['{{B}}/p1', '{{B}}/p2'], { transform: 'post', label: 'P' }] },
            ],
        },
        runs: start(),
    },
    addRequests: {
        pages: {},
        plans: {
            '/': [
                {
                    add: [
                        [
                            '{{B}}/1',
                            { url: '{{B}}/2', label: 'X', userData: { z: 1 } },
                            { url: '{{B}}/2', uniqueKey: 'two' },
                            {
                                url: '{{B}}/post',
                                method: 'POST',
                                payload: '{"a":1}',
                                headers: { 'content-type': 'application/json' },
                            },
                            { url: '{{B}}/post', method: 'POST', payload: '{"a":2}', useExtendedUniqueKey: true },
                            { url: '{{B}}/f#a', keepUrlFragment: true },
                        ],
                        { label: 'D', userData: { q: 2 } },
                    ],
                },
                { add: [['{{B}}/1', '{{B}}/', '{{B}}/9'], { limit: 2, skipLog: 1, exclude: ['**/9'] }] },
            ],
        },
        runs: start(),
    },
    routes: {
        routes: [null, 'DETAIL', 'B'],
        pages: { '/': pg('r', ['/d1', '/d2']) },
        plans: {
            '/': [
                { enqueue: { label: 'DETAIL', userData: { k: [1, null, { x: 'ž' }] } } },
                { add: [['{{B}}/b'], { label: 'B' }] },
            ],
            '/d1': [{ push: { d: 1 } }],
            '*': [],
        },
        runs: [['{{B}}/', { url: '{{B}}/nolabel', label: 'NOPE' }]],
    },
    routesMissing: {
        routes: ['A'],
        pages: {},
        plans: {},
        runs: [[{ url: '{{B}}/a', label: 'A' }, { url: '{{B}}/b', label: 'B' }, '{{B}}/c']],
    },
    retry500: {
        pages: {
            '/a': [{ status: 500, body: 'x' }, { status: 502, body: '' }, pg('ok')],
            '/b': { status: 500, body: '<title>Err</title>' + 'y'.repeat(300) },
            '/c': {
                status: 503,
                headers: { 'content-type': 'application/json' },
                body: '{"message":"later","code":5}',
            },
            '/d': { status: 500, headers: { 'content-type': 'application/json' }, body: '{"error":{"x":1}}' },
        },
        onError: {},
        options: { maxRequestRetries: 2 },
        runs: [['{{B}}/a', '{{B}}/b', '{{B}}/c', '{{B}}/d']],
    },
    statuses: {
        pages: Object.fromEntries(
            [200, 201, 204, 300, 304, 400, 402, 404, 405, 410, 418, 451, 499].map((s) => [
                '/s' + s,
                { status: s, body: s === 204 || s === 304 ? '' : html('s' + s) },
            ]),
        ),
        plans: { '*': [{ page: 1 }, { body: 1 }] },
        options: { maxRequestRetries: 1 },
        runs: [[200, 201, 204, 300, 304, 400, 402, 404, 405, 410, 418, 451, 499].map((s) => '{{B}}/s' + s)],
    },
    blocked: {
        pages: {
            '/401': { status: 401, body: html('x') },
            '/403': [{ status: 403, body: html('x') }, pg('ok')],
            '/429': { status: 429, body: '' },
        },
        onError: {},
        options: { maxRequestRetries: 2 },
        runs: [['{{B}}/401', '{{B}}/403', '{{B}}/429']],
    },
    blockedCustom: {
        pages: {
            '/401': { status: 401, body: html('x') },
            '/404': { status: 404, body: html('x') },
            '/500': { status: 500, body: html('e') },
            '/410': { status: 410, body: html('g') },
        },
        onError: {},
        options: {
            maxRequestRetries: 1,
            blockedStatusCodes: [404],
            ignoreHttpErrorStatusCodes: [500],
            additionalHttpErrorStatusCodes: [410],
        },
        runs: [['{{B}}/401', '{{B}}/404', '{{B}}/500', '{{B}}/410']],
    },
    cloudflare: {
        pages: {
            '/cf': {
                status: 200,
                body: html('Just a moment...', [], '<iframe src="https://challenges.cloudflare.com/x"></iframe>'),
            },
            '/t': {
                status: 200,
                body: html(
                    'x',
                    [],
                    '<div id="turnstile-wrapper"><iframe src="https://challenges.cloudflare.com/cdn"></iframe></div>',
                ),
            },
        },
        onError: {},
        options: { maxRequestRetries: 1, retryOnBlocked: true },
        runs: [['{{B}}/cf', '{{B}}/t']],
    },
    throws: {
        pages: {},
        plans: {
            '/e': [
                [
                    { push: { n: 1 } },
                    { set: ['K', { a: 1 }] },
                    { add: [['{{B}}/added']] },
                    { throw: ['Error', 'boom'] },
                ],
                [{ get: 'K' }, { push: { n: 2 } }],
            ],
            '/nr': [{ push: 1 }, { throw: ['NonRetryable', 'nr'] }],
            '/r': [
                [{ throw: ['Retry', 'r'] }],
                [{ throw: ['Retry', 'r'] }],
                [{ throw: ['Retry', 'r'] }],
                [{ throw: ['Retry', 'r'] }],
                [{ throw: ['Retry', 'r'] }],
                [],
            ],
            '/s': [[{ throw: ['Session', 's'] }], [{ throw: ['Session', 's'] }], [{ throw: ['Session', 's'] }], []],
            '/s2': [{ throw: ['Session', 'always'] }],
        },
        onError: {},
        options: { maxRequestRetries: 2 },
        runs: [['{{B}}/e', '{{B}}/nr', '{{B}}/r', '{{B}}/s', '{{B}}/s2']],
    },
    critical: {
        pages: {},
        plans: { '/a': [{ push: { a: 1 } }], '/c': [{ throw: ['Critical', 'halt'] }] },
        onError: {},
        runs: [['{{B}}/a', '{{B}}/c', '{{B}}/d']],
    },
    perRequestRetries: {
        pages: {},
        plans: { '*': [{ throw: ['Error', 'x'] }] },
        onError: {},
        options: { maxRequestRetries: 2 },
        runs: [
            [
                { url: '{{B}}/0', maxRetries: 0 },
                { url: '{{B}}/1', maxRetries: 1 },
                { url: '{{B}}/4', maxRetries: 4 },
                { url: '{{B}}/n', noRetry: true },
                '{{B}}/d',
            ],
        ],
    },
    errorHandlerEdits: {
        pages: {},
        plans: { '*': [{ throw: ['Error', 'x'] }] },
        onError: {
            '/a': [{ userData: { seen: 1 } }, { push: { from: 'err' } }],
            '/b': [{ noRetry: true }],
            '/c': [{ throw: ['Error', 'in handler'] }],
            '/d': [{ throw: ['NonRetryable', 'nr'] }],
            '/s': [{ skip: 'bye' }],
        },
        onFailed: {
            '/a': [{ push: { failed: 1 } }, { add: [['{{B}}/fromfailed']] }],
            '/fromfailed': [{ throw: ['Error', 'failed handler throws'] }],
        },
        options: { maxRequestRetries: 1 },
        runs: [['{{B}}/a', '{{B}}/b', '{{B}}/d', '{{B}}/s', '{{B}}/c']],
    },
    redirects: {
        pages: {
            '/301': { status: 301, headers: { location: '/t1' } },
            '/302': { status: 302, headers: { location: '{{L}}/t2' } },
            '/307': { status: 307, headers: { location: '/t3?x=1' } },
            '/308': { status: 308, headers: { location: 't4' } },
            '/303': { status: 303, headers: { location: '/t5' } },
            '/noloc': { status: 302, body: html('noloc') },
            '/loop': { status: 302, headers: { location: '/loop' } },
            '/chain': { status: 302, headers: { location: '/chain2' } },
            '/chain2': { status: 302, headers: { location: '/t1#frag' } },
            '/t1': pg('t1', ['r1']),
            '/t2': pg('t2', ['/r2', '{{B}}/r2']),
            '/t3?x=1': leaf,
            '/t4': leaf,
            '/t5': leaf,
        },
        plans: { '*': [{ page: 1 }, { enqueue: {} }] },
        options: { maxRequestRetries: 1 },
        runs: [['301', '302', '307', '308', '303', 'noloc', 'loop', 'chain'].map((p) => '{{B}}/' + p)],
    },
    redirectSkip: {
        pages: {
            '/': pg('r', ['/out', '/in']),
            '/out': { status: 302, headers: { location: '{{L}}/away' } },
            '/in': { status: 302, headers: { location: '/home' } },
            '/away': leaf,
            '/home': leaf,
        },
        plans: { '/': [{ enqueue: {} }], '*': [{ page: 1 }] },
        runs: start(),
    },
    postRedirects: {
        pages: {
            '/301': { status: 301, headers: { location: '/t' } },
            '/303': { status: 303, headers: { location: '/t' } },
            '/307': { status: 307, headers: { location: '/t' } },
            '/307x': { status: 307, headers: { location: '{{L}}/t' } },
        },
        plans: { '*': [{ page: 1 }] },
        options: { maxRequestRetries: 1 },
        runs: [
            ['301', '303', '307', '307x'].map((p) => ({
                url: '{{B}}/' + p,
                method: 'POST',
                payload: 'a=1',
                headers: {
                    'content-type': 'application/x-www-form-urlencoded',
                    authorization: 'tok',
                    'x-test': '1',
                    cookie: 'z=9',
                },
            })),
        ],
    },
    cookies: {
        pages: {
            '/': {
                headers: {
                    'set-cookie': [
                        'a=1; Path=/',
                        'b=2; Path=/x',
                        'c=3; Max-Age=0',
                        'd=4; Domain=example.com',
                        'e=5; HttpOnly',
                    ],
                },
                body: html('c'),
            },
        },
        options: { sessionPool: { maxPoolSize: 1 } },
        plans: {},
        runs: [['{{B}}/', '{{B}}/x/y', '{{B}}/z', { url: '{{B}}/h', headers: { Cookie: 'a=9; q=7' } }]],
    },
    cookiesOff: {
        pages: { '/': { headers: { 'set-cookie': 'a=1' }, body: html('c') } },
        options: { sessionPool: { maxPoolSize: 1 }, saveResponseCookies: false },
        runs: [['{{B}}/', '{{B}}/z']],
    },
    sessionsUsage: {
        pages: {},
        options: { sessionPool: { maxPoolSize: 1, sessionOptions: { maxUsageCount: 2, maxErrorScore: 1 } } },
        plans: { '/2': [[{ throw: ['Error', 'x'] }], []] },
        runs: [['{{B}}/1', '{{B}}/2', '{{B}}/3', '{{B}}/4']],
    },
    maxRequests: {
        pages: many,
        plans: { '*': [{ push: { x: 1 } }, { enqueue: { skipLog: 1 } }] },
        options: { maxRequestsPerCrawl: 4 },
        runs: start('/m0'),
    },
    maxRequestsStart: {
        pages: {},
        options: { maxRequestsPerCrawl: 2 },
        runs: [['1', '2', '3', '4'].map((x) => '{{B}}/' + x), ['{{B}}/5', '{{B}}/6', '{{B}}/7']],
    },
    maxRequestsZero: { pages: {}, options: { maxRequestsPerCrawl: 0 }, runs: [['{{B}}/1']] },
    depth: {
        pages: many,
        plans: { '*': [{ enqueue: { skipLog: 1 } }, { add: [['{{B}}/extra?from=' + 'x'], { skipLog: 1 }] }] },
        options: { maxCrawlDepth: 2 },
        runs: start('/m0'),
    },
    timeout: {
        pages: {},
        plans: { '/slow': [{ push: { a: 1 } }, { sleep: 1500 }, { push: { a: 2 } }] },
        onError: {},
        options: { requestHandlerTimeoutSecs: 0.3, maxRequestRetries: 1 },
        runs: [['{{B}}/slow', '{{B}}/fast']],
    },
    navTimeout: {
        pages: { '/slow': { delay: 1500, body: 'x' } },
        onError: {},
        options: { navigationTimeoutSecs: 0.3, maxRequestRetries: 1 },
        runs: [['{{B}}/slow', '{{B}}/fast']],
    },
    connReset: {
        ignoreSessions: true,
        pages: { '/x': { destroy: true } },
        onError: {},
        options: { maxRequestRetries: 1 },
        runs: [['{{B}}/x', 'http://127.0.0.1:9/refused', 'http://nonexistent.invalid/']],
    },
    types: {
        pages: {
            '/json': { headers: { 'content-type': 'application/json' }, body: '{"a":[1,2]}' },
            '/pdf': { headers: { 'content-type': 'application/pdf' }, body: '%PDF' },
            '/txt': { headers: { 'content-type': 'text/plain' }, body: '<title>t</title>' },
            '/none': { headers: { 'content-type': null }, body: html('none') },
            '/xhtml': {
                headers: { 'content-type': 'application/xhtml+xml' },
                body: '<html xmlns="http://www.w3.org/1999/xhtml"><head><title>X</title></head><body><p/><b>q</b></body></html>',
            },
            '/rss': {
                headers: { 'content-type': 'application/rss+xml' },
                body: '<rss><title>R</title><Item>1</Item></rss>',
            },
            '/xml': { headers: { 'content-type': 'text/xml' }, body: '<?xml version="1.0"?><r><title>Q</title></r>' },
            '/upper': { headers: { 'content-type': 'TEXT/HTML; Charset=UTF-8' }, body: html('up') },
            '/bad': { headers: { 'content-type': ';;;' }, body: html('bad') },
            '/empty': { body: '' },
            '/guess.html': { headers: { 'content-type': null }, body: html('g') },
            '/guess.png': { headers: { 'content-type': null }, body: html('g') },
        },
        plans: { '*': [{ body: 1 }, { json: 1 }] },
        onError: {},
        options: { maxRequestRetries: 1 },
        runs: [
            [
                'json',
                'pdf',
                'txt',
                'none',
                'xhtml',
                'rss',
                'xml',
                'upper',
                'bad',
                'empty',
                'guess.html',
                'guess.png',
            ].map((p) => '{{B}}/' + p),
        ],
    },
    mimes: {
        pages: {
            '/json': { headers: { 'content-type': 'application/json' }, body: '{"a":[1,2]}' },
            '/badjson': { headers: { 'content-type': 'application/json' }, body: '{a' },
            '/pdf': { headers: { 'content-type': 'application/pdf' }, body: '%PDF' },
            '/txt': { headers: { 'content-type': 'text/plain' }, body: 'plain' },
        },
        plans: { '*': [{ json: 1 }, { body: 1 }] },
        onError: {},
        options: {
            maxRequestRetries: 0,
            additionalMimeTypes: ['application/pdf', 'text/plain', 'application/json', 'image/*'],
        },
        runs: [['json', 'badjson', 'pdf', 'txt'].map((p) => '{{B}}/' + p)],
    },
    charsets: {
        pages: {
            '/h': {
                headers: { 'content-type': 'text/html; charset=windows-1250' },
                b64: Buffer.from([0x3c, 0x62, 0x3e, 0x8e, 0x9e, 0xe8, 0x3c, 0x2f, 0x62, 0x3e]).toString('base64'),
            },
            '/m': {
                headers: { 'content-type': 'text/html' },
                b64: Buffer.concat([
                    Buffer.from('<meta charset="iso-8859-2"><b>'),
                    Buffer.from([0xbe, 0xe8]),
                    Buffer.from('</b>'),
                ]).toString('base64'),
            },
            '/u': { headers: { 'content-type': 'text/html' }, body: '\ufeff<b>žluť</b>' },
            '/inv': {
                headers: { 'content-type': 'text/html; charset=utf-8' },
                b64: Buffer.from([0x3c, 0x62, 0x3e, 0xff, 0xc5, 0x3c, 0x2f, 0x62, 0x3e]).toString('base64'),
            },
            '/unk': { headers: { 'content-type': 'text/html; charset=nope' }, body: '<b>é</b>' },
        },
        plans: { '*': [{ text: 'b' }, { body: 1 }] },
        runs: [['h', 'm', 'u', 'inv', 'unk'].map((p) => '{{B}}/' + p)],
    },
    robots: {
        pages: {
            '/robots.txt': {
                headers: { 'content-type': 'text/plain' },
                body: 'User-agent: *\nDisallow: /no\nAllow: /no/yes\n',
            },
            '/': pg('r', ['/no/1', '/no/yes', '/ok']),
        },
        plans: { '/': [{ enqueue: { skipLog: 1 } }] },
        options: { respectRobotsTxtFile: true },
        runs: [['{{B}}/', '{{B}}/no', '{{L}}/no']],
    },
    robotsAgent: {
        pages: {
            '/robots.txt': {
                headers: { 'content-type': 'text/plain' },
                body: 'User-agent: bot\nDisallow: /\nUser-agent: *\nAllow: /\n',
            },
        },
        options: { respectRobotsTxtFile: { userAgent: 'Bot/1.0' } },
        runs: [['{{B}}/x']],
    },
    robots500: {
        pages: { '/robots.txt': { status: 500 } },
        options: { respectRobotsTxtFile: true },
        runs: [['{{B}}/x', '{{B}}/y']],
    },
    state: {
        pages: {},
        plans: {
            '/a': [{ inc: 1 }],
            '/b': [[{ inc: 10 }, { throw: ['Error', 'x'] }], [{ inc: 100 }]],
            '/c': [{ inc: 1000 }],
        },
        runs: [['{{B}}/a', '{{B}}/b', '{{B}}/c']],
    },
    kvs: {
        pages: {},
        plans: {
            '/a': [
                { set: ['obj', { a: 1, ž: [null, 1.5, 1e21] }] },
                { set: ['str', 'text'] },
                { set: ['n', 5] },
                { set: ['arr', [1]] },
                { set: ['b', false] },
                { get: 'obj' },
                { get: 'str' },
                { get: 'none' },
            ],
            '/b': [{ get: 'obj' }, { get: 'str' }, { get: 'n' }, { set: ['obj', null] }, { get: 'obj' }],
            '/c': [{ get: 'obj' }],
        },
        runs: [['{{B}}/a', '{{B}}/b', '{{B}}/c']],
    },
    datasets: {
        pages: {},
        plans: {
            '/a': [
                { push: [{ a: 1 }, { b: 2 }] },
                { push: [] },
                { pushTo: ['named', { c: 3 }] },
                { push: { u: 'é\u2028"\\', f: 1.0, big: 123456789012 } },
            ],
            '/bad': [{ push: 'str' }],
            '/bad2': [{ push: [1] }],
        },
        options: { maxRequestRetries: 0 },
        runs: [['{{B}}/a', '{{B}}/bad', '{{B}}/bad2']],
    },
    nontransactional: {
        pages: {},
        plans: {
            '/a': [
                [{ push: { a: 1 } }, { set: ['k', 1] }, { throw: ['Error', 'x'] }],
                [{ get: 'k' }, { push: { a: 2 } }],
            ],
        },
        options: { transactionalStorage: false },
        runs: [['{{B}}/a']],
    },
    send: {
        pages: {
            '/api': { headers: { 'content-type': 'application/json' }, body: '{"ok":1}' },
            '/set': { headers: { 'set-cookie': 's=1' }, body: '' },
            '/err': { status: 500, body: 'bad' },
        },
        plans: {
            '/a': [
                { send: { url: '{{B}}/set' } },
                { send: { url: '{{B}}/api', method: 'POST', body: 'raw' } },
                { send: { url: '{{B}}/api', method: 'PUT', headers: { 'x-test': 'v' }, body: '{}' } },
                { send: { url: '{{B}}/err' } },
                { send: {} },
            ],
            '/p': [{ send: {} }],
        },
        runs: [['{{B}}/a', { url: '{{B}}/p', method: 'POST', payload: 'pp', headers: { 'x-test': '1' } }]],
    },
    skipNav: {
        pages: {},
        plans: { '/s': [{ push: { s: 1 } }], '/t': [{ page: 1 }] },
        onError: {},
        runs: [
            [
                { url: '{{B}}/s', skipNavigation: true },
                { url: '{{B}}/t', skipNavigation: true },
            ],
        ],
    },
    skipManual: {
        pages: {},
        plans: { '/a': [{ push: { a: 1 } }, { skip: 'why' }], '/b': [{ skip: null }] },
        runs: [['{{B}}/a', '{{B}}/b', '{{B}}/c']],
    },
    stop: {
        pages: {},
        plans: { '/2': [{ push: { a: 1 } }, { stop: 1 }] },
        runs: [['{{B}}/1', '{{B}}/2', '{{B}}/3'], ['{{B}}/4']],
    },
    runTwice: {
        pages: { '/f': { status: 500 } },
        options: { maxRequestRetries: 1 },
        plans: { '*': [{ page: 1 }] },
        runs: [['{{B}}/1', '{{B}}/f'], ['{{B}}/1', '{{B}}/2', '{{B}}/f'], []],
    },
    runOptions: {
        pages: {},
        options: { run: { label: 'S', userData: { u: 1 }, exclude: ['**/x'], limit: 3 } },
        runs: [['{{B}}/1', '{{B}}/x', { url: '{{B}}/2', label: 'O' }, '{{B}}/3', '{{B}}/4']],
    },
    methods: {
        pages: {},
        plans: { '*': [{ page: 1 }] },
        runs: [
            ['GET', 'HEAD', 'POST', 'PUT', 'DELETE', 'PATCH', 'OPTIONS'].map((m) => ({
                url: '{{B}}/' + m,
                method: m,
                ...(m === 'POST' || m === 'PUT' ? { payload: 'ž=1' } : {}),
            })),
        ],
    },
    dupStart: {
        pages: {},
        runs: [['{{B}}/a', '{{B}}/a/', '{{B}}/a#x', '{{B}}/a?b=1&a=2', '{{B}}/a?a=2&b=1', '{{B}}/A']],
    },
    emptyRun: { pages: {}, runs: [[]] },
    concurrent: {
        unordered: true,
        pages: many,
        options: { maxConcurrency: 8 },
        plans: { '*': [{ page: 1 }, { enqueue: {} }] },
        runs: start('/m0'),
    },
    throttle: {
        pages: { '/a': [{ status: 429, headers: { 'retry-after': '1' } }, pg('ok')] },
        options: { sameDomainDelaySecs: 0.1, maxRequestRetries: 1 },
        onError: {},
        runs: [['{{B}}/a', '{{B}}/b']],
    },
};

// A scenario that names a path without a page for it gets a leaf, or its page `*`.
for (const scenario of Object.values(scenarios)) {
    const { '*': page = leaf, ...pages } = scenario.pages;
    scenario.pages = pages;
    const text = JSON.stringify([scenario.runs, scenario.plans ?? {}, scenario.onFailed ?? {}, pages]);
    for (const [, path] of text.matchAll(/(?:\{\{[BL]\}\}|[">])(\/[\w/.?=&-]*)/g)) {
        pages[path] ??= path === '/robots.txt' ? { status: 404 } : page;
    }
}
