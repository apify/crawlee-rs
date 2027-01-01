// Makes up scenarios. The same seed and index give the same scenario, so that a name such as
// `r7-12` (seed 7, number 12) is all it takes to run one again.

/** Numbers from 0 to 1 (xorshift32), which `Math.random` cannot repeat. */
function generator(seed, index) {
    let x = (seed * 7919 + index * 104729 + 1) >>> 0 || 1;
    return () => {
        x = (x ^ (x << 13)) >>> 0;
        x ^= x >>> 17;
        x = (x ^ (x << 5)) >>> 0;
        return x / 2 ** 32;
    };
}

const PATHS = Array.from({ length: 8 }, (_, i) => `/p${i}`);
// No cookie below has the path of the encoded link, as JS decodes it to compare them.
const LINKS = [
    ...PATHS,
    ...PATHS,
    '/p1#x',
    '/p2?a=1&b=2',
    '/p2?b=2&a=1',
    '{{L}}/p3',
    '{{L}}/p4',
    'p5',
    './p6/',
    'mailto:a@b.c',
    '/P1',
    '/b/x.html',
    'https://sub.localhost/q',
    '/p7?utm_source=1',
    '/%70%31',
    '/ž',
    '/a b',
    '/p1/../p2',
    '?self',
    '',
];
/** Nothing listens there. */
const REFUSED = '//127.0.0.1:1/z';

export function randomScenario(seed, index) {
    const random = generator(seed, index);
    const int = (n) => Math.floor(random() * n);
    const pick = (list) => list[int(list.length)];
    const chance = (p) => random() < p;
    /** `options` with each value made by its function, and left out with the given chance. */
    const some = (options) =>
        Object.fromEntries(
            Object.entries(options)
                .filter(([, [p]]) => chance(p))
                .map(([name, [, make]]) => [name, make()]),
        );

    // Every error of a connection retires the session in Rust (see `allowed-differences.md`), which
    // shows when the crawl has only one.
    const oneSession = chance(0.3);
    const links = oneSession ? LINKS : [...LINKS, REFUSED];

    const html = (title) => {
        const base = chance(0.1) ? `<base href="${pick(['/b/', '{{L}}/', 'p3/'])}">` : '';
        const anchors = Array.from(
            { length: int(6) },
            () => `<a ${chance(0.2) ? 'class="k" ' : ''}href="${pick(links)}">l</a>`,
        );
        return `<html><head><title>${title}</title>${base}</head><body>${anchors.join('')}<p>x ${title}</p></body></html>`;
    };
    const location = () =>
        encodeURI(pick(links) || '/p0')
            .replaceAll('%25', '%')
            .replaceAll('%7B%7BL%7D%7D', '{{L}}');
    const response = (title) => {
        const kind = random();
        if (kind < 0.62) return { body: html(title) };
        if (kind < 0.72) return { status: pick([500, 501, 502, 503]), body: pick(['', 'error', html('error')]) };
        if (kind < 0.78) return { status: pick([401, 403, 429]), body: 'no' };
        if (kind < 0.84) return { status: pick([400, 404, 410]), body: html('not found') };
        if (kind < 0.94) return { status: pick([301, 302, 303, 307, 308]), headers: { location: location() } };
        if (kind < 0.97) {
            const type = pick(['application/json', 'text/plain', 'application/xml', 'image/png']);
            return { headers: { 'content-type': type }, body: pick(['{"a":1}', '<r><title>q</title></r>']) };
        }
        return { headers: { 'set-cookie': `c${int(3)}=${int(9)}; Path=${pick(['/', '/p2'])}` }, body: html(title) };
    };
    const pages = {};
    for (const path of [...PATHS, '/b/x.html', '/P1', '/p2?a=1&b=2', '/p6/']) {
        pages[path] = chance(0.25)
            ? [response(path), response(`${path}-2`), { body: html(`${path}-3`) }]
            : response(path);
    }
    pages['/robots.txt'] = { headers: { 'content-type': 'text/plain' }, body: 'User-agent: *\nDisallow: /p4\n' };

    const addOptions = () =>
        some({
            strategy: [0.3, () => pick(['all', 'same-origin', 'same-domain', 'same-hostname'])],
            include: [0.2, () => [pick(['**/p[1-4]*', '{{B}}/**', '**/*.html'])]],
            exclude: [0.2, () => [pick(['**/p3', { re: 'p[56]' }])]],
            limit: [0.2, () => 1 + int(3)],
            forefront: [0.2, () => true],
            label: [0.2, () => pick(['A', 'B'])],
            userData: [0.2, () => ({ u: int(5) })],
            transform: [0.15, () => pick(['skipB', 'unchanged', 'key', 'post'])],
            skipLog: [0.4, () => true],
        });
    const request = () => {
        const url = `{{B}}${pick(PATHS)}`;
        if (chance(0.5)) return url;
        const post = chance(0.2) ? { method: 'POST', payload: `p${int(3)}`, useExtendedUniqueKey: chance(0.5) } : {};
        const options = some({
            userData: [0.3, () => ({ own: 1 })],
            uniqueKey: [0.3, () => `uk${int(4)}`],
            noRetry: [0.2, () => true],
            maxRetries: [0.2, () => int(3)],
        });
        return { url, ...options, ...post };
    };
    // The steps that an error handler can take too, which has no page.
    const plainSteps = [
        () => ({ push: { v: int(100) } }),
        () => ({ add: [Array.from({ length: 1 + int(3) }, request), addOptions()] }),
        () => ({ set: [`k${int(3)}`, { v: int(9) }] }),
        () => ({ get: `k${int(3)}` }),
        () => ({ inc: 1 + int(5) }),
        () => ({ send: { url: `{{B}}${pick(PATHS)}` } }),
        () => ({ userData: { m: int(4) } }),
    ];
    const pageSteps = [
        ...plainSteps,
        () => ({ page: 1 }),
        () => ({ enqueue: {} }),
        () => ({
            enqueue: {
                ...addOptions(),
                ...some({ selector: [0.15, () => 'a.k'], baseUrl: [0.1, () => '{{L}}/b/'] }),
            },
        }),
        () => ({ text: pick(['a.k', 'p', 'a:first', 'title, p']) }),
    ];
    /** One to three steps, and then an error of one of `errors`, or a skip, if there are any. */
    const plan = (errors = []) => {
        const steps = Array.from({ length: 1 + int(3) }, () => pick(pageSteps)());
        if (errors.length > 0) {
            steps.push(
                chance(0.15) ? { skip: pick(['a message', null]) } : { throw: [pick(errors), `error ${int(5)}`] },
            );
        }
        return steps;
    };
    // A page that always throws a `RetryRequestError` is retried for ever.
    const lasting = ['Error', 'Error', 'NonRetryable', 'Session'];
    const passing = [...lasting, 'Retry'];
    const plans = { '*': plan() };
    for (const path of PATHS) {
        if (!chance(0.6)) continue;
        plans[path] = chance(0.5)
            ? plan(chance(0.15) ? lasting : [])
            : [plan(chance(0.7) ? passing : []), plan(chance(0.4) ? passing : []), plan()];
    }

    const options = {
        maxRequestRetries: int(4),
        maxRequestsPerCrawl: chance(0.3) ? 1 + int(8) : 25,
        ...some({
            maxCrawlDepth: [0.3, () => int(4)],
            ignoreHttpErrorStatusCodes: [0.15, () => [500]],
            additionalHttpErrorStatusCodes: [0.15, () => [404]],
            blockedStatusCodes: [0.15, () => [403, 410]],
            transactionalStorage: [0.15, () => false],
            respectRobotsTxtFile: [0.1, () => true],
            run: [0.2, () => ({ ...some({ label: [0.5, () => 'A'] }), userData: { r: 1 } })],
        }),
    };
    if (oneSession) {
        options.sessionPool = {
            maxPoolSize: 1,
            sessionOptions: { maxUsageCount: 2 + int(4), maxErrorScore: 1 + int(2) },
        };
    }
    return {
        pages,
        plans,
        options,
        runs: Array.from({ length: chance(0.25) ? 2 : 1 }, () =>
            Array.from({ length: 1 + int(3) }, () => `{{B}}${pick(PATHS)}`),
        ),
        ignoreSessions: !oneSession,
        ...some({
            routes: [
                0.3,
                () =>
                    pick([
                        [null, 'A'],
                        [null, 'A', 'B'],
                        [null, 'A', 'B'],
                    ]),
            ],
            onError: [0.5, () => ({ '*': chance(0.3) ? [pick(plainSteps)()] : [] })],
            onFailed: [0.2, () => ({ '*': [{ push: { failed: 1 } }] })],
        }),
    };
}
