package resident

const residentStealthScript = `(() => {
	try {
		Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
	} catch (_) {}
})();`

// residentBridgeScript 在常驻 gemini.google.com/app 页面内安装零耦合、抗版本混淆的常驻桥接层：
// 1. 通过 "waa-pa.clients6.google.com" 与 ".snapshot({<key>:...})" 语义指纹动态定位 Google 原生 WAA 单例，实时签发成对的 (botguardResponse, botguardSalt)；
// 2. 通过页面原生 fetch + ReadableStream + Runtime.addBinding(__cpaStreamPush) 直接走真实 Chromium HTTP/3 QUIC 传输 processSession。
const residentBridgeScript = `(() => {
	if (window.__cpaResident && window.__cpaResident.version === 1) {
		return;
	}

	const CHANNEL_URL = "https://geminiweb-pa.clients6.google.com/v1/processSession";
	const streams = new Map();
	let cachedWaa = null;

	function toHex(bytes) {
		let out = "";
		for (let i = 0; i < bytes.length; i++) {
			out += bytes[i].toString(16).padStart(2, "0");
		}
		return out;
	}

	function randomSaltHex() {
		const buf = new Uint8Array(16);
		window.crypto.getRandomValues(buf);
		return toHex(buf);
	}

	async function sha256Hex(text) {
		const encoded = new TextEncoder().encode(text);
		const digest = await window.crypto.subtle.digest("SHA-256", encoded);
		return toHex(new Uint8Array(digest));
	}

	function withTimeout(promise, ms, label) {
		let timer = null;
		const timeout = new Promise((_, reject) => {
			timer = setTimeout(() => reject(new Error(label || "timeout")), ms);
		});
		return Promise.race([
			Promise.resolve(promise).finally(() => {
				if (timer !== null) clearTimeout(timer);
			}),
			timeout,
		]);
	}

	function findWaaInfo() {
		const ns = window.default_BardChatUi;
		if (!ns || typeof ns !== "object") {
			return { factory: null, clientKey: "", factoryKey: "", snapshotKey: "fxd" };
		}
		if (cachedWaa && cachedWaa.ns === ns && typeof cachedWaa.factory === "function") {
			return cachedWaa;
		}

		let clientKey = "";
		let factoryKey = "";
		let factory = null;
		let snapshotKey = "fxd";
		const keys = Object.keys(ns);

		for (let i = 0; i < keys.length; i++) {
			const k = keys[i];
			const v = ns[k];
			if (typeof v !== "function") continue;
			let src = "";
			try {
				src = Function.prototype.toString.call(v);
			} catch (_) {
				continue;
			}
			if (!clientKey && src.indexOf("waa-pa.clients6.google.com") !== -1) {
				clientKey = k;
				if (src.indexOf("isDisposed") !== -1) {
					factoryKey = k;
					factory = v;
				}
			}
			if (snapshotKey === "fxd" && v.prototype && typeof v.prototype.snapshot === "function") {
				try {
					const ssrc = Function.prototype.toString.call(v.prototype.snapshot);
					const m = ssrc.match(/\.snapshot\(\{\s*([A-Za-z0-9_$]+)\s*:\s*[A-Za-z0-9_$]+\s*\}\)/);
					if (m && m[1]) {
						snapshotKey = m[1];
					}
				} catch (_) {}
			}
		}

		if (!factory && clientKey) {
			const needleDot = "." + clientKey + "(";
			const needleBare = clientKey + "(";
			for (let i = 0; i < keys.length; i++) {
				const k = keys[i];
				if (k === clientKey) continue;
				const v = ns[k];
				if (typeof v !== "function") continue;
				let src = "";
				try {
					src = Function.prototype.toString.call(v);
				} catch (_) {
					continue;
				}
				if (src.length < 450 && src.indexOf("isDisposed") !== -1 && (src.indexOf(needleDot) !== -1 || src.indexOf(needleBare) !== -1)) {
					factoryKey = k;
					factory = v;
					break;
				}
			}
		}

		const info = { ns, factory, clientKey, factoryKey, snapshotKey };
		if (factory) {
			cachedWaa = info;
		}
		return info;
	}

	function pushEvent(payload) {
		try {
			if (typeof window.__cpaStreamPush === "function") {
				window.__cpaStreamPush(JSON.stringify(payload));
			}
		} catch (_) {}
	}

	window.__cpaResident = {
		version: 1,

		health() {
			const host = location.hostname || "";
			const path = location.pathname || "";
			const wiz = window.WIZ_global_data || null;
			const snlm0e = wiz && typeof wiz.SNlM0e === "string" ? wiz.SNlM0e : "";
			const email = wiz && typeof wiz.oPEP7c === "string" ? wiz.oPEP7c : "";
			const hasNamespace = !!(window.default_BardChatUi && typeof window.default_BardChatUi === "object");
			const waa = findWaaInfo();
			return {
				host,
				path,
				signedIn: host === "gemini.google.com" && snlm0e.length > 0,
				hasWiz: snlm0e.length > 0,
				email,
				hasNamespace,
				hasWaa: typeof waa.factory === "function",
				waaClientKey: waa.clientKey || "",
				waaFactoryKey: waa.factoryKey || "",
				snapshotKey: waa.snapshotKey || "fxd",
				activeStreams: streams.size,
			};
		},

		async signBotGuard(prompt, cid, prqid, prsid) {
			const t0 = performance.now();
			try {
				const waa = findWaaInfo();
				if (typeof waa.factory !== "function") {
					return { ok: false, error: "waa factory not ready" };
				}
				const inst = waa.factory();
				if (!inst || typeof inst.snapshot !== "function") {
					cachedWaa = null;
					return { ok: false, error: "waa instance missing snapshot()" };
				}
				const salt = randomSaltHex();
				const qh = await sha256Hex((prompt || "") + salt);
				const arg = {};
				arg[waa.snapshotKey || "fxd"] = {
					qh,
					cid: cid || "",
					prqid: prqid || "",
					prsid: prsid || "",
				};
				const response = await withTimeout(inst.snapshot(arg), 12000, "waa snapshot timeout");
				if (typeof response !== "string" || response.length === 0) {
					return { ok: false, error: "empty waa snapshot response" };
				}
				return {
					ok: true,
					response,
					salt,
					elapsedMs: Math.max(0, Math.round(performance.now() - t0)),
				};
			} catch (err) {
				return {
					ok: false,
					error: err && err.message ? String(err.message) : String(err),
				};
			}
		},

		async openChannel(query) {
			try {
				const resp = await fetch(CHANNEL_URL + "?" + query, {
					method: "POST",
					credentials: "include",
					mode: "cors",
					headers: {
						"Content-Type": "application/x-www-form-urlencoded",
					},
					body: "count=0",
				});
				const gsessionid = resp.headers.get("x-http-session-id") || "";
				const body = await resp.text();
				return { ok: true, status: resp.status, gsessionid, body };
			} catch (err) {
				return { ok: false, error: err && err.message ? String(err.message) : String(err) };
			}
		},

		async sendChannel(query, body) {
			try {
				const resp = await fetch(CHANNEL_URL + "?" + query, {
					method: "POST",
					credentials: "include",
					mode: "cors",
					headers: {
						"Content-Type": "application/x-www-form-urlencoded",
					},
					body: body || "",
				});
				try {
					await resp.text();
				} catch (_) {}
				return { ok: true, status: resp.status };
			} catch (err) {
				return { ok: false, error: err && err.message ? String(err.message) : String(err) };
			}
		},

		startStream(streamId, query) {
			if (streams.has(streamId)) {
				try { streams.get(streamId).abort(); } catch (_) {}
				streams.delete(streamId);
			}
			const ctrl = new AbortController();
			streams.set(streamId, ctrl);
			(async () => {
				try {
					const resp = await fetch(CHANNEL_URL + "?" + query, {
						method: "GET",
						credentials: "include",
						mode: "cors",
						signal: ctrl.signal,
					});
					if (!resp.ok) {
						let errBody = "";
						try { errBody = await resp.text(); } catch (_) {}
						pushEvent({
							id: streamId,
							type: "err",
							status: resp.status,
							err: "HTTP " + resp.status + (errBody ? ": " + errBody.slice(0, 200) : ""),
						});
						return;
					}
					if (!resp.body || typeof resp.body.getReader !== "function") {
						const full = await resp.text();
						if (full) {
							pushEvent({ id: streamId, type: "chunk", data: full });
						}
						pushEvent({ id: streamId, type: "eof" });
						return;
					}
					const reader = resp.body.getReader();
					const decoder = new TextDecoder("utf-8");
					for (;;) {
						const step = await reader.read();
						if (step.done) {
							const tail = decoder.decode();
							if (tail) {
								pushEvent({ id: streamId, type: "chunk", data: tail });
							}
							pushEvent({ id: streamId, type: "eof" });
							return;
						}
						if (step.value && step.value.byteLength > 0) {
							const chunk = decoder.decode(step.value, { stream: true });
							if (chunk) {
								pushEvent({ id: streamId, type: "chunk", data: chunk });
							}
						}
					}
				} catch (err) {
					if (!ctrl.signal.aborted) {
						pushEvent({
							id: streamId,
							type: "err",
							err: err && err.message ? String(err.message) : String(err),
						});
					}
				} finally {
					if (streams.get(streamId) === ctrl) {
						streams.delete(streamId);
					}
				}
			})();
			return { ok: true };
		},

		abortStream(streamId) {
			const ctrl = streams.get(streamId);
			if (ctrl) {
				streams.delete(streamId);
				try { ctrl.abort(); } catch (_) {}
			}
			return { ok: true };
		},

		terminateChannel(query) {
			try {
				const url = CHANNEL_URL + "?" + query;
				if (navigator.sendBeacon && navigator.sendBeacon(url)) {
					return { ok: true };
				}
				fetch(url, {
					method: "POST",
					credentials: "include",
					mode: "no-cors",
					keepalive: true,
				}).catch(() => {});
				return { ok: true };
			} catch (err) {
				return { ok: false, error: err && err.message ? String(err.message) : String(err) };
			}
		},
	};
})();`
