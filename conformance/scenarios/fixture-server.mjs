// Serves the pages of a scenario and logs the requests it gets.
//
// `scenario.pages` maps a path to a response `{ status, headers, body | b64, delay, destroy }`, or to
// an array of them: one per visit, of which the last repeats. Other paths are a 404.

import { createServer } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';

const LOGGED_HEADERS = ['cookie', 'content-type', 'referer', 'authorization', 'x-test', 'origin'];

/** Replaces `{{B}}` and `{{L}}` by the two hosts of the server. */
export const withHosts = (text, port) =>
    text.replaceAll('{{B}}', `http://127.0.0.1:${port}`).replaceAll('{{L}}', `http://localhost:${port}`);

export async function serve(scenario) {
    let log = [];
    let visits = {};
    const server = createServer(async (req, res) => {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const host = req.headers.host.startsWith('localhost:') ? 'L' : 'B';
        const url = host + req.url;
        const visit = (visits[url] = (visits[url] ?? 0) + 1);
        const headers = Object.fromEntries(
            LOGGED_HEADERS.filter((name) => name in req.headers).map((name) => [name, req.headers[name]]),
        );
        log.push({ method: req.method, url, headers, body: Buffer.concat(chunks).toString() });

        let page = scenario.pages[req.url] ?? scenario.pages[req.url.split('?')[0]] ?? { status: 404, body: 'nope' };
        if (Array.isArray(page)) page = page[Math.min(visit, page.length) - 1];
        if (page.delay) await sleep(page.delay);
        if (page.destroy) {
            req.socket.destroy();
            return;
        }
        res.statusCode = page.status ?? 200;
        for (const [name, value] of Object.entries({ 'content-type': 'text/html; charset=utf-8', ...page.headers })) {
            if (value !== null) res.setHeader(name, typeof value === 'string' ? withHosts(value, port) : value);
        }
        res.end(page.b64 ? Buffer.from(page.b64, 'base64') : withHosts(page.body ?? '', port));
    });
    await new Promise((resolve, reject) => server.on('error', reject).listen(0, '0.0.0.0', resolve));
    const { port } = server.address();
    return {
        port,
        /** The requests since the last call; the pages start over. */
        takeLog() {
            const taken = log;
            log = [];
            visits = {};
            return taken;
        },
        close() {
            server.closeAllConnections();
            server.close();
        },
    };
}
