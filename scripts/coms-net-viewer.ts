// coms-net-viewer — read-only browser visualizer for the coms-net hub.
//
// Reads ~/.pi/coms-net/projects/<project>/server.json + server.secret.json,
// opens an SSE stream against /v1/observe, and re-broadcasts events to any
// browser that connects to this bridge's own SSE endpoint.
//
// Run:   bun scripts/coms-net-viewer.ts
//        (then open http://127.0.0.1:53999 in a browser)
//
// Env:
//   PI_COMS_NET_PROJECT    — project name (default "default")
//   PI_PROJECT             — legacy project-name alias
//   PI_COMS_NET_VIEWER_PORT — viewer HTTP port (default 53999)
//   PI_COMS_NET_VIEWER_HOST — viewer bind host (default 127.0.0.1)

import * as fs from "node:fs";
import * as path from "node:path";
import * as os from "node:os";

const PROJECT = process.env.PI_COMS_NET_PROJECT || process.env.PI_PROJECT || "default";
const VIEWER_PORT = Number(process.env.PI_COMS_NET_VIEWER_PORT || 53999);
const VIEWER_HOST = process.env.PI_COMS_NET_VIEWER_HOST || "127.0.0.1";
const REG_DIR = path.join(os.homedir(), ".pi", "coms-net", "projects", PROJECT);

type HubInfo = { local_url: string; token: string };

function readHubInfo(): HubInfo {
	const serverJsonPath = path.join(REG_DIR, "server.json");
	const secretPath = path.join(REG_DIR, "server.secret.json");
	if (!fs.existsSync(serverJsonPath)) {
		throw new Error(`hub not running: ${serverJsonPath} missing — start hub first via 'just coms-net-server'`);
	}
	const sj = JSON.parse(fs.readFileSync(serverJsonPath, "utf8"));
	const local_url: string = sj.local_url;
	let token: string = process.env.PI_COMS_NET_AUTH_TOKEN ?? "";
	if (!token && fs.existsSync(secretPath)) {
		token = JSON.parse(fs.readFileSync(secretPath, "utf8")).token;
	}
	if (!token) throw new Error("no auth token: missing server.secret.json and PI_COMS_NET_AUTH_TOKEN unset");
	return { local_url, token };
}

// ─── In-memory observer state ────────────────────────────────────────────────

type Agent = {
	session_id: string;
	name: string;
	model?: string;
	color?: string;
	purpose?: string;
	status?: string;
	context_used_pct?: number;
	queue_depth?: number;
};

type ViewerEvent = {
	id: number;
	ts: string;
	event: string;
	data: any;
};

const agents = new Map<string, Agent>();
const recent: ViewerEvent[] = [];
const MAX_RECENT = 500;
let nextEventId = 0;
let hubConnected = false;

const browsers = new Set<{
	enqueue: (frame: string) => void;
	close: () => void;
}>();

function pushEvent(event: string, data: any): void {
	const evt: ViewerEvent = {
		id: ++nextEventId,
		ts: new Date().toISOString(),
		event,
		data,
	};
	recent.push(evt);
	if (recent.length > MAX_RECENT) recent.shift();
	const frame = sseFrame(event, { ...data, _eid: evt.id, _ts: evt.ts });
	for (const b of browsers) {
		try { b.enqueue(frame); } catch { /* dead */ }
	}
}

function applyEvent(event: string, data: any): void {
	if (event === "snapshot") {
		agents.clear();
		for (const a of data.agents ?? []) agents.set(a.session_id, a);
	} else if (event === "agent_joined") {
		const a = data.agent;
		if (a) agents.set(a.session_id, a);
	} else if (event === "agent_left") {
		if (data.session_id) agents.delete(data.session_id);
	} else if (event === "agent_updated" || event === "agent_stale") {
		const a = data.agent;
		if (a && agents.has(a.session_id)) {
			agents.set(a.session_id, { ...agents.get(a.session_id)!, ...a });
		}
	}
}

function sseFrame(event: string, data: unknown): string {
	const json = JSON.stringify(data);
	return `event: ${event}\ndata: ${json}\n\n`;
}

// ─── Upstream: connect to hub /v1/observe ────────────────────────────────────

async function connectUpstream(): Promise<void> {
	while (true) {
		let info: HubInfo;
		try {
			info = readHubInfo();
		} catch (e: any) {
			console.error("[viewer] cannot read hub info:", e.message, "— retrying in 3s");
			pushEvent("viewer_hub_state", { connected: false, reason: e.message });
			hubConnected = false;
			await new Promise(r => setTimeout(r, 3000));
			continue;
		}

		const url = `${info.local_url}/v1/observe?project=${encodeURIComponent(PROJECT)}`;
		console.log(`[viewer] connecting upstream: ${url}`);
		try {
			const res = await fetch(url, {
				headers: {
					authorization: `Bearer ${info.token}`,
					accept: "text/event-stream",
				},
			});
			if (!res.ok || !res.body) {
				console.error(`[viewer] upstream ${res.status}: ${await res.text().catch(() => "")}`);
				pushEvent("viewer_hub_state", { connected: false, reason: `http_${res.status}` });
				hubConnected = false;
				await new Promise(r => setTimeout(r, 2000));
				continue;
			}
			hubConnected = true;
			pushEvent("viewer_hub_state", { connected: true, hub_url: info.local_url });

			await parseSseStream(res.body, (event, data) => {
				applyEvent(event, data);
				pushEvent(event, data);
			});
			console.warn("[viewer] upstream stream closed; reconnecting…");
			hubConnected = false;
			pushEvent("viewer_hub_state", { connected: false, reason: "eof" });
		} catch (e: any) {
			console.error("[viewer] upstream error:", e.message);
			hubConnected = false;
			pushEvent("viewer_hub_state", { connected: false, reason: e.message });
		}
		await new Promise(r => setTimeout(r, 1500));
	}
}

async function parseSseStream(
	body: ReadableStream<Uint8Array>,
	onEvent: (event: string, data: any) => void,
): Promise<void> {
	const reader = body.getReader();
	const dec = new TextDecoder("utf-8");
	let buf = "";
	let currentEvent = "message";
	let currentData: string[] = [];

	while (true) {
		const { done, value } = await reader.read();
		if (done) return;
		buf += dec.decode(value, { stream: true });

		let nl: number;
		while ((nl = buf.indexOf("\n")) >= 0) {
			let line = buf.slice(0, nl);
			buf = buf.slice(nl + 1);
			if (line.endsWith("\r")) line = line.slice(0, -1);

			if (line === "") {
				if (currentData.length > 0) {
					const dataStr = currentData.join("\n");
					let parsed: any;
					try { parsed = JSON.parse(dataStr); } catch { parsed = dataStr; }
					try { onEvent(currentEvent, parsed); } catch (e) {
						console.error("[viewer] event handler error:", e);
					}
				}
				currentEvent = "message";
				currentData = [];
				continue;
			}
			if (line.startsWith(":")) continue; // comment / keepalive
			if (line.startsWith("event:")) {
				currentEvent = line.slice(6).trim();
			} else if (line.startsWith("data:")) {
				currentData.push(line.slice(5).replace(/^ /, ""));
			}
			// ignore id: / retry: lines
		}
	}
}

// ─── Browser-facing HTTP + SSE ───────────────────────────────────────────────

const VIEWER_HTML_PATH = path.join(import.meta.dir, "coms-net-viewer.html");

function serveHtml(): Response {
	let html: string;
	try {
		html = fs.readFileSync(VIEWER_HTML_PATH, "utf8");
	} catch {
		return new Response("viewer HTML not found", { status: 500 });
	}
	return new Response(html, {
		status: 200,
		headers: { "content-type": "text/html; charset=utf-8" },
	});
}

function serveEvents(req: Request): Response {
	const enc = new TextEncoder();
	let handle: { enqueue: (frame: string) => void; close: () => void } | null = null;

	const stream = new ReadableStream<Uint8Array>({
		start(controller) {
			let closed = false;
			handle = {
				enqueue(frame: string) {
					if (closed) return;
					try { controller.enqueue(enc.encode(frame)); } catch { closed = true; }
				},
				close() {
					if (closed) return;
					closed = true;
					try { controller.close(); } catch { /* */ }
				},
			};
			browsers.add(handle);

			// initial state
			handle.enqueue(sseFrame("viewer_hello", {
				project: PROJECT,
				hub_connected: hubConnected,
			}));
			handle.enqueue(sseFrame("snapshot", {
				project: PROJECT,
				agents: [...agents.values()],
			}));
			for (const e of recent) {
				handle.enqueue(sseFrame(e.event, { ...e.data, _eid: e.id, _ts: e.ts, _replay: true }));
			}

			const onAbort = () => {
				if (closed) return;
				closed = true;
				if (handle) browsers.delete(handle);
				try { controller.close(); } catch { /* */ }
			};
			try { req.signal.addEventListener("abort", onAbort); } catch { /* */ }
		},
		cancel() {
			if (handle) browsers.delete(handle);
		},
	});

	return new Response(stream, {
		status: 200,
		headers: {
			"content-type": "text/event-stream; charset=utf-8",
			"cache-control": "no-cache, no-transform",
			connection: "keep-alive",
			"x-accel-buffering": "no",
		},
	});
}

const Bun = (globalThis as any).Bun;

const server = Bun.serve({
	hostname: VIEWER_HOST,
	port: VIEWER_PORT,
	idleTimeout: 0,
	fetch(req: Request) {
		const url = new URL(req.url);
		if (url.pathname === "/" || url.pathname === "/index.html") return serveHtml();
		if (url.pathname === "/events") return serveEvents(req);
		if (url.pathname === "/health") return new Response(JSON.stringify({ ok: true, hub_connected: hubConnected }), {
			headers: { "content-type": "application/json" },
		});
		return new Response("not found", { status: 404 });
	},
});

console.log(`[viewer] http://${VIEWER_HOST}:${server.port}  (project=${PROJECT})`);
console.log(`[viewer] open this URL in your browser`);

void connectUpstream();

process.on("SIGINT", () => { try { server.stop(); } catch { /* */ } process.exit(0); });
process.on("SIGTERM", () => { try { server.stop(); } catch { /* */ } process.exit(0); });
