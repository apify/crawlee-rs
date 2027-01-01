// Runs the same crawls with Crawlee for JS and with crawlee-rs, and compares what happened: the
// calls of the handlers, the requests the server got, the error messages, the statistics and the
// stored files. Exits with 1 if anything differs. See `conformance/README.md`.
//
//   CRAWLEE_JS_DIR=/path/to/crawlee node conformance/scenarios/compare.mjs [options] [names]
//
// Without names, it runs the written scenarios (`scenarios.mjs`).
//
//   --random N   run N random scenarios instead (`random.mjs`)
//   --seed S     the seed of their contents, random by default
//   --verbose    also print what both sides did
//
// A random scenario is named after its seed and number, and can be run again by it: `r7-12`.

import { spawn, spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { availableParallelism, tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { parseArgs } from 'node:util';

import { serve } from './fixture-server.mjs';
import { randomScenario } from './random.mjs';
import { scenarios as written } from './scenarios.mjs';

const ROOT = resolve(import.meta.dirname, '..', '..');
const TARGET = resolve(ROOT, process.env.CARGO_TARGET_DIR ?? 'target');
const COMMANDS = {
    JS: [process.execPath, '--experimental-transform-types', '--no-warnings', join(import.meta.dirname, 'crawl.mjs')],
    Rust: [join(TARGET, 'debug', 'examples', 'crawl_scenario')],
};
const CRAWL_TIMEOUT_MILLIS = 60_000;
/** Of a scenario, unless `--verbose`. */
const MAX_DIFFERENCES_SHOWN = 20;

const { values: args, positionals: names } = parseArgs({
    allowPositionals: true,
    options: { random: { type: 'string' }, seed: { type: 'string' }, verbose: { type: 'boolean' } },
});

/** What a crawl prints, or why it failed. */
function run([command, ...commandArgs], env) {
    return new Promise((done, fail) => {
        const child = spawn(command, commandArgs, { env: { ...process.env, ...env }, timeout: CRAWL_TIMEOUT_MILLIS });
        let output = '';
        let errors = '';
        child.stdout.on('data', (data) => (output += data));
        child.stderr.on('data', (data) => (errors += data));
        child.on('error', fail);
        child.on('close', (code, signal) => {
            const [, result] = output.split('\n@@');
            done(result ? JSON.parse(result) : { failure: `${signal ?? code}: ${(errors + output).slice(-1500)}` });
        });
    });
}

/** The files below `directory`, by path. */
function files(directory) {
    if (!existsSync(directory)) return {};
    return Object.fromEntries(
        readdirSync(directory, { recursive: true, withFileTypes: true })
            .filter((entry) => entry.isFile())
            .map((entry) => join(entry.parentPath, entry.name))
            .sort()
            .map((path) => {
                const text = readFileSync(path, 'utf8');
                let content = text;
                try {
                    content = JSON.parse(text);
                } catch {
                    // Not a JSON record.
                }
                return [path.slice(directory.length + 1), content];
            }),
    );
}

const lowercaseKeys = (object) =>
    Object.fromEntries(Object.entries(object).map(([key, value]) => [key.toLowerCase(), value]));
const omit = (object, pattern) => Object.fromEntries(Object.entries(object).filter(([key]) => !pattern.test(key)));

/** The stored files, without what is different in every run: times and random ids. */
function readStorage(directory) {
    const storage = {};
    for (const [path, content] of Object.entries(files(directory))) {
        if (/__metadata__/.test(path)) {
            storage[path] = omit(content, /^(accessed|created|modified)_?At$|^id$|^size$/i);
        } else if (/STATISTICS/.test(path)) {
            storage[path] = {
                ...omit(content, /Millis|At$|PerMinute|errors|retryErrors|statsId|Duration|Timestamp/i),
                keys: Object.keys(content).sort(),
            };
        } else if (/SESSION_POOL_STATE/.test(path)) {
            storage[path] = {
                usable: content.usableSessionsCount,
                retired: content.retiredSessionsCount,
                sessions: content.sessions
                    .map((session) => [
                        session.usageCount,
                        session.errorScore,
                        session.maxErrorScore,
                        session.maxUsageCount,
                        Object.keys(session).sort().join(),
                    ])
                    .sort(),
            };
        } else if (/PERSISTENCE_OWNERS/.test(path)) {
            storage[path] = JSON.parse(JSON.stringify(content).replaceAll('CheerioCrawler', 'HtmlCrawler'));
        } else if (path.startsWith('request_queues')) {
            const request = omit(content, /_?At$|^id$|order_?No$/i);
            request.errorMessages = request.errorMessages?.length;
            if (request.userData?.__crawlee) delete request.userData.__crawlee.sessionId;
            request.headers = lowercaseKeys(request.headers ?? {});
            storage[path] = request;
        } else {
            storage[path] = content;
        }
    }
    return storage;
}

const sortKeys = (value) => {
    if (Array.isArray(value)) return value.map(sortKeys);
    if (value === null || typeof value !== 'object') return value;
    return Object.fromEntries(
        Object.keys(value)
            .sort()
            .map((key) => [key, sortKeys(value[key])]),
    );
};
const text = (value) => JSON.stringify(sortKeys(value)) ?? 'nothing';
const byText = (a, b) => (text(a) < text(b) ? -1 : 1);

/** Takes the differences listed in `allowed-differences.md` out of a result. */
function normalize(result, scenario) {
    const { trace = [], runs = [] } = result.crawl;
    for (const event of [...trace, ...runs]) {
        if (!event.error) continue;
        event.error = event.error
            // Names of the API in messages: `skipNavigation` is `skip_navigation`.
            .replace(/`[^`]*`/g, '`…`')
            .replace('The `…` method is', 'The `…` property is')
            // The HTTP libraries and JSON parsers word their errors on their own.
            .replace(/(Failed to connect|Detected a|error sending|Connection|Remote protocol)[^]*/, '(network error)')
            .replace(/.*(JSON at|at line).*/, '(JSON error)');
    }
    // The callbacks of requests skipped together run at the same time.
    for (let start = 0; start < trace.length; start++) {
        let end = start;
        while (trace[end]?.t.startsWith('skip')) end++;
        const skipped = trace.slice(start, end).sort((a, b) => (a.t < b.t ? -1 : Number(a.t > b.t)));
        trace.splice(start, skipped.length, ...skipped);
        start = Math.max(start, end - 1);
    }
    if (scenario.unordered) {
        trace.sort(byText);
        result.requests.sort(byText);
    }
    for (const path of Object.keys(result.storage)) {
        if (/SESSION_POOL_STATE/.test(path) && scenario.ignoreSessions) delete result.storage[path];
        if (/datasets/.test(path) && scenario.unordered) delete result.storage[path];
    }
    return result;
}

/** Of a list, only the first element that differs: those after it mostly differ because of it. */
function differences(js, rust, path, found = []) {
    if (text(js) === text(rust)) return found;
    const before = found.length;
    const nested = [js, rust].every((value) => value !== null && typeof value === 'object');
    if (nested && Array.isArray(js) === Array.isArray(rust)) {
        for (const key of new Set([...Object.keys(js), ...Object.keys(rust)])) {
            differences(js[key], rust[key], `${path} ${key}`, found);
            if (Array.isArray(js) && found.length > before) break;
        }
    } else {
        found.push(`${path}:\n      JS   ${text(js).slice(0, 300)}\n      Rust ${text(rust).slice(0, 300)}`);
    }
    return found;
}

/** A crawl that took no session saves no pool in JS, and an empty one in Rust. */
function ignoreUnusedPool(js, rust) {
    const key = 'key_value_stores/default/CRAWLEE_SESSION_POOL_STATE_0';
    if (js.storage[key] || rust.storage[key]?.sessions.length > 0) return;
    delete rust.storage[key];
    delete rust.storage[`${key}.__metadata__.json`];
    for (const { storage } of [js, rust]) {
        delete storage['key_value_stores/default/CRAWLEE_PERSISTENCE_OWNERS']?.CRAWLEE_SESSION_POOL_STATE_0;
    }
}

async function compare(name, scenario) {
    const directory = mkdtempSync(join(tmpdir(), 'crawlee-scenario-'));
    const server = await serve(scenario);
    try {
        const file = join(directory, 'scenario.json');
        writeFileSync(file, JSON.stringify(scenario));
        const results = {};
        // One after the other, as both need the port: it is a part of the unique keys.
        for (const [side, command] of Object.entries(COMMANDS)) {
            const storage = join(directory, side);
            const crawl = await run([...command, file, server.port], {
                CRAWLEE_STORAGE_DIR: storage,
                CRAWLEE_LOG_LEVEL: 'OFF',
                RUST_LOG: 'off',
            });
            const result = { crawl, requests: server.takeLog(), storage: readStorage(storage) };
            if (args.verbose) console.log(`${name}, ${side}:`, JSON.stringify(result, null, 2));
            results[side] = normalize(result, scenario);
        }
        const failures = Object.entries(results).filter(([, { crawl }]) => crawl.failure);
        if (failures.length > 0) return failures.map(([side, { crawl }]) => `  ${side} failed: ${crawl.failure}`);
        ignoreUnusedPool(results.JS, results.Rust);
        return differences(results.JS, results.Rust, ' ');
    } finally {
        server.close();
        rmSync(directory, { recursive: true, force: true });
    }
}

function selectScenarios() {
    if (args.random !== undefined) {
        const seed = Number(args.seed ?? Math.floor(Math.random() * 100_000));
        console.log(`Random scenarios with --seed ${seed}`);
        return Array.from({ length: Number(args.random) }, (_, i) => [`r${seed}-${i}`, randomScenario(seed, i)]);
    }
    if (names.length === 0) return Object.entries(written);
    return names.map((name) => {
        const random = /^r(\d+)-(\d+)$/.exec(name);
        const scenario = random ? randomScenario(Number(random[1]), Number(random[2])) : written[name];
        if (!scenario) throw new Error(`There is no scenario ${name}`);
        return [name, scenario];
    });
}

if (!process.env.CRAWLEE_JS_DIR) {
    throw new Error('Set CRAWLEE_JS_DIR to a checkout of apify/crawlee with dependencies installed.');
}
process.env.CRAWLEE_JS_DIR = resolve(process.env.CRAWLEE_JS_DIR);
const scenarios = selectScenarios();
const build = spawnSync('cargo', ['build', '--quiet', '-p', 'crawlee', '--example', 'crawl_scenario'], {
    cwd: ROOT,
    stdio: 'inherit',
});
if (build.status !== 0) process.exit(1);

const queue = [...scenarios];
let different = 0;
async function work() {
    for (let next = queue.shift(); next; next = queue.shift()) {
        const [name, scenario] = next;
        const found = await compare(name, scenario);
        if (found.length === 0) continue;
        different++;
        const shown = args.verbose ? found : found.slice(0, MAX_DIFFERENCES_SHOWN);
        const rest = found.length - shown.length;
        console.log([`${name} differs:`, ...shown, ...(rest > 0 ? [`  and ${rest} more`] : [])].join('\n'));
    }
}
await Promise.all(Array.from({ length: Math.max(1, Math.floor(availableParallelism() / 2)) }, work));
console.log(`${scenarios.length - different} of ${scenarios.length} scenarios are the same`);
process.exitCode = different > 0 ? 1 : 0;
