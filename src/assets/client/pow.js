
        // ---- UUID helper (safe on non-HTTPS LAN origins where crypto.randomUUID is unavailable) ----
        function generateUuid() {
            if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
                try { return crypto.randomUUID(); } catch (e) {}
            }
            if (typeof crypto !== 'undefined' && typeof crypto.getRandomValues === 'function') {
                const bytes = new Uint8Array(16);
                crypto.getRandomValues(bytes);
                bytes[6] = (bytes[6] & 0x0f) | 0x40;
                bytes[8] = (bytes[8] & 0x3f) | 0x80;
                const hex = Array.from(bytes, b => b.toString(16).padStart(2, '0'));
                return `${hex.slice(0, 4).join('')}-${hex.slice(4, 6).join('')}-${hex.slice(6, 8).join('')}-${hex.slice(8, 10).join('')}-${hex.slice(10, 16).join('')}`;
            }
            return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => {
                const r = Math.random() * 16 | 0;
                return (c === 'x' ? r : (r & 0x3 | 0x8)).toString(16);
            });
        }

        // ---- Proof-of-Work Browser Anti-Bot Solver ----
        // Pure-JS SHA-256 runs inside a Blob Web Worker so solving never blocks
        // UI rendering and works on both HTTPS and plain-HTTP LAN deployments.
        const POW_SHA256_CORE = `
            const K = new Uint32Array([
                0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
                0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
                0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
                0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
                0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
                0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
                0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
                0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2
            ]);
            const W = new Uint32Array(64);

            function utf8Bytes(str) {
                if (typeof TextEncoder !== 'undefined') {
                    return new TextEncoder().encode(str);
                }
                const out = [];
                for (let i = 0; i < str.length; i++) {
                    let c = str.charCodeAt(i);
                    if (c < 0x80) out.push(c);
                    else if (c < 0x800) out.push(0xc0 | (c >> 6), 0x80 | (c & 0x3f));
                    else if (c >= 0xd800 && c <= 0xdbff && i + 1 < str.length) {
                        const c2 = str.charCodeAt(++i);
                        const cp = 0x10000 + (((c & 0x3ff) << 10) | (c2 & 0x3ff));
                        out.push(0xf0 | (cp >> 18), 0x80 | ((cp >> 12) & 0x3f), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
                    } else {
                        out.push(0xe0 | (c >> 12), 0x80 | ((c >> 6) & 0x3f), 0x80 | (c & 0x3f));
                    }
                }
                return new Uint8Array(out);
            }

            function sha256MeetsDifficulty(prefixBytes, nonceStr, bits) {
                const nLen = nonceStr.length;
                const totalLen = prefixBytes.length + nLen;
                const paddedLen = ((totalLen + 9 + 63) >> 6) << 6;
                const buf = new Uint8Array(paddedLen);
                buf.set(prefixBytes, 0);
                for (let i = 0; i < nLen; i++) {
                    buf[prefixBytes.length + i] = nonceStr.charCodeAt(i);
                }
                buf[totalLen] = 0x80;
                const bitLen = totalLen * 8;
                buf[paddedLen - 4] = (bitLen >>> 24) & 0xff;
                buf[paddedLen - 3] = (bitLen >>> 16) & 0xff;
                buf[paddedLen - 2] = (bitLen >>> 8) & 0xff;
                buf[paddedLen - 1] = bitLen & 0xff;

                let h0 = 0x6a09e667, h1 = 0xbb67ae85, h2 = 0x3c6ef372, h3 = 0xa54ff53a;
                let h4 = 0x510e527f, h5 = 0x9b05688c, h6 = 0x1f83d9ab, h7 = 0x5be0cd19;

                for (let off = 0; off < paddedLen; off += 64) {
                    for (let i = 0; i < 16; i++) {
                        const j = off + i * 4;
                        W[i] = ((buf[j] << 24) | (buf[j + 1] << 16) | (buf[j + 2] << 8) | buf[j + 3]) >>> 0;
                    }
                    for (let i = 16; i < 64; i++) {
                        const x0 = W[i - 15];
                        const s0 = ((x0 >>> 7) | (x0 << 25)) ^ ((x0 >>> 18) | (x0 << 14)) ^ (x0 >>> 3);
                        const x1 = W[i - 2];
                        const s1 = ((x1 >>> 17) | (x1 << 15)) ^ ((x1 >>> 19) | (x1 << 13)) ^ (x1 >>> 10);
                        W[i] = (W[i - 16] + s0 + W[i - 7] + s1) >>> 0;
                    }
                    let a = h0, b = h1, c = h2, d = h3, e = h4, f = h5, g = h6, h = h7;
                    for (let i = 0; i < 64; i++) {
                        const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
                        const ch = (e & f) ^ (~e & g);
                        const t1 = (h + S1 + ch + K[i] + W[i]) >>> 0;
                        const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
                        const maj = (a & b) ^ (a & c) ^ (b & c);
                        const t2 = (S0 + maj) >>> 0;
                        h = g; g = f; f = e; e = (d + t1) >>> 0;
                        d = c; c = b; b = a; a = (t1 + t2) >>> 0;
                    }
                    h0 = (h0 + a) >>> 0; h1 = (h1 + b) >>> 0; h2 = (h2 + c) >>> 0; h3 = (h3 + d) >>> 0;
                    h4 = (h4 + e) >>> 0; h5 = (h5 + f) >>> 0; h6 = (h6 + g) >>> 0; h7 = (h7 + h) >>> 0;
                }

                if (bits <= 0) return true;
                if (bits < 32) return (h0 >>> (32 - bits)) === 0;
                if (h0 !== 0) return false;
                const rem = bits - 32;
                if (rem === 0) return true;
                return (h1 >>> (32 - rem)) === 0;
            }
        `;

        function solvePowInWorker(challenge, difficulty) {
            return new Promise((resolve, reject) => {
                if (typeof Worker === 'undefined' || typeof Blob === 'undefined' || typeof URL === 'undefined' || !URL.createObjectURL) {
                    reject(new Error('Web Worker unavailable'));
                    return;
                }
                const workerCode = `
                    ${POW_SHA256_CORE}
                    self.onmessage = function(ev) {
                        const { challenge, difficulty } = ev.data;
                        const prefix = utf8Bytes(challenge + ':');
                        let nonce = 0;
                        while (true) {
                            const s = String(nonce);
                            if (sha256MeetsDifficulty(prefix, s, difficulty)) {
                                self.postMessage({ nonce: s });
                                return;
                            }
                            nonce++;
                        }
                    };
                `;
                let url = null;
                let worker = null;
                try {
                    const blob = new Blob([workerCode], { type: 'application/javascript' });
                    url = URL.createObjectURL(blob);
                    worker = new Worker(url);
                } catch (err) {
                    if (url) URL.revokeObjectURL(url);
                    reject(err);
                    return;
                }

                const cleanup = () => {
                    try { if (worker) worker.terminate(); } catch (e) {}
                    try { if (url) URL.revokeObjectURL(url); } catch (e) {}
                };

                worker.onmessage = (ev) => {
                    cleanup();
                    if (ev.data && ev.data.nonce !== undefined) {
                        resolve(ev.data.nonce);
                    } else {
                        reject(new Error('Invalid PoW worker response'));
                    }
                };
                worker.onerror = (err) => {
                    cleanup();
                    reject(err);
                };
                worker.postMessage({ challenge, difficulty });
            });
        }

        const POW_K = new Uint32Array([
            0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
            0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
            0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
            0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
            0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
            0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
            0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
            0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2
        ]);
        const POW_W = new Uint32Array(64);

        function powUtf8Bytes(str) {
            if (typeof TextEncoder !== 'undefined') {
                return new TextEncoder().encode(str);
            }
            const out = [];
            for (let i = 0; i < str.length; i++) {
                let c = str.charCodeAt(i);
                if (c < 0x80) out.push(c);
                else if (c < 0x800) out.push(0xc0 | (c >> 6), 0x80 | (c & 0x3f));
                else if (c >= 0xd800 && c <= 0xdbff && i + 1 < str.length) {
                    const c2 = str.charCodeAt(++i);
                    const cp = 0x10000 + (((c & 0x3ff) << 10) | (c2 & 0x3ff));
                    out.push(0xf0 | (cp >> 18), 0x80 | ((cp >> 12) & 0x3f), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
                } else {
                    out.push(0xe0 | (c >> 12), 0x80 | ((c >> 6) & 0x3f), 0x80 | (c & 0x3f));
                }
            }
            return new Uint8Array(out);
        }

        function powSha256MeetsDifficulty(prefixBytes, nonceStr, bits) {
            const nLen = nonceStr.length;
            const totalLen = prefixBytes.length + nLen;
            const paddedLen = ((totalLen + 9 + 63) >> 6) << 6;
            const buf = new Uint8Array(paddedLen);
            buf.set(prefixBytes, 0);
            for (let i = 0; i < nLen; i++) {
                buf[prefixBytes.length + i] = nonceStr.charCodeAt(i);
            }
            buf[totalLen] = 0x80;
            const bitLen = totalLen * 8;
            buf[paddedLen - 4] = (bitLen >>> 24) & 0xff;
            buf[paddedLen - 3] = (bitLen >>> 16) & 0xff;
            buf[paddedLen - 2] = (bitLen >>> 8) & 0xff;
            buf[paddedLen - 1] = bitLen & 0xff;

            let h0 = 0x6a09e667, h1 = 0xbb67ae85, h2 = 0x3c6ef372, h3 = 0xa54ff53a;
            let h4 = 0x510e527f, h5 = 0x9b05688c, h6 = 0x1f83d9ab, h7 = 0x5be0cd19;

            for (let off = 0; off < paddedLen; off += 64) {
                for (let i = 0; i < 16; i++) {
                    const j = off + i * 4;
                    POW_W[i] = ((buf[j] << 24) | (buf[j + 1] << 16) | (buf[j + 2] << 8) | buf[j + 3]) >>> 0;
                }
                for (let i = 16; i < 64; i++) {
                    const x0 = POW_W[i - 15];
                    const s0 = ((x0 >>> 7) | (x0 << 25)) ^ ((x0 >>> 18) | (x0 << 14)) ^ (x0 >>> 3);
                    const x1 = POW_W[i - 2];
                    const s1 = ((x1 >>> 17) | (x1 << 15)) ^ ((x1 >>> 19) | (x1 << 13)) ^ (x1 >>> 10);
                    POW_W[i] = (POW_W[i - 16] + s0 + POW_W[i - 7] + s1) >>> 0;
                }
                let a = h0, b = h1, c = h2, d = h3, e = h4, f = h5, g = h6, h = h7;
                for (let i = 0; i < 64; i++) {
                    const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
                    const ch = (e & f) ^ (~e & g);
                    const t1 = (h + S1 + ch + POW_K[i] + POW_W[i]) >>> 0;
                    const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
                    const maj = (a & b) ^ (a & c) ^ (b & c);
                    const t2 = (S0 + maj) >>> 0;
                    h = g; g = f; f = e; e = (d + t1) >>> 0;
                    d = c; c = b; b = a; a = (t1 + t2) >>> 0;
                }
                h0 = (h0 + a) >>> 0; h1 = (h1 + b) >>> 0; h2 = (h2 + c) >>> 0; h3 = (h3 + d) >>> 0;
                h4 = (h4 + e) >>> 0; h5 = (h5 + f) >>> 0; h6 = (h6 + g) >>> 0; h7 = (h7 + h) >>> 0;
            }

            if (bits <= 0) return true;
            if (bits < 32) return (h0 >>> (32 - bits)) === 0;
            if (h0 !== 0) return false;
            const rem = bits - 32;
            if (rem === 0) return true;
            return (h1 >>> (32 - rem)) === 0;
        }

        function solvePowMainThreadFallback(challenge, difficulty) {
            return new Promise((resolve) => {
                const prefix = powUtf8Bytes(challenge + ':');
                let nonce = 0;
                function step() {
                    const end = nonce + 2048;
                    for (; nonce < end; nonce++) {
                        const s = String(nonce);
                        if (powSha256MeetsDifficulty(prefix, s, difficulty)) {
                            resolve(s);
                            return;
                        }
                    }
                    setTimeout(step, 0);
                }
                step();
            });
        }

        async function solvePowChallenge(challenge, difficulty) {
            if (!challenge || !difficulty || difficulty <= 0) {
                return null;
            }
            try {
                return await solvePowInWorker(challenge, difficulty);
            } catch (e) {
                return await solvePowMainThreadFallback(challenge, difficulty);
            }
        }

        async function fetchAndSolvePow(action, room) {
            const params = new URLSearchParams({ action });
            if (action === 'join' && room) {
                params.set('room', room);
            }
            const res = await fetch('/api/pow/challenge?' + params.toString(), {
                cache: 'no-store'
            });
            if (!res.ok) {
                throw new Error('Failed to fetch anti-bot challenge (' + res.status + ')');
            }
            const data = await res.json();
            if (!data.enabled || !data.challenge) {
                return { enabled: false, challenge: null, nonce: null, expiresAt: 0 };
            }
            const nonce = await solvePowChallenge(data.challenge, data.difficulty);
            return {
                enabled: true,
                challenge: data.challenge,
                nonce,
                difficulty: data.difficulty,
                expiresAt: data.expiresAt || 0
            };
        }

        let joinPowCache = {
            room: null,
            promise: null,
            result: null
        };

        function clearJoinPowCache() {
            joinPowCache = { room: null, promise: null, result: null };
        }

        function prewarmJoinPow(room) {
            if (!room) return null;
            // Skip prewarming if user already holds a resume token or admin key for this room.
            try {
                if (sessionStorage.getItem('rustrooms_resume_' + room) || localStorage.getItem('rustrooms_admin_' + room)) {
                    return null;
                }
            } catch (e) {}

            const nowSecs = Math.floor(Date.now() / 1000);
            if (joinPowCache.room === room) {
                if (joinPowCache.result && (!joinPowCache.result.enabled || joinPowCache.result.expiresAt > nowSecs + 15)) {
                    return Promise.resolve(joinPowCache.result);
                }
                if (joinPowCache.promise) {
                    return joinPowCache.promise;
                }
            }

            const p = fetchAndSolvePow('join', room)
                .then((res) => {
                    if (joinPowCache.room === room && joinPowCache.promise === p) {
                        joinPowCache.result = res;
                        joinPowCache.promise = null;
                    }
                    return res;
                })
                .catch((err) => {
                    if (joinPowCache.room === room && joinPowCache.promise === p) {
                        joinPowCache.promise = null;
                        joinPowCache.result = null;
                    }
                    throw err;
                });

            joinPowCache = { room, promise: p, result: null };
            return p;
        }

        async function consumeJoinPow(room) {
            if (!room) return { enabled: false, challenge: null, nonce: null };
            const nowSecs = Math.floor(Date.now() / 1000);

            if (joinPowCache.room === room) {
                if (joinPowCache.promise) {
                    try {
                        const res = await joinPowCache.promise;
                        clearJoinPowCache();
                        if (!res.enabled || res.expiresAt > nowSecs + 5) {
                            return res;
                        }
                    } catch (e) {
                        clearJoinPowCache();
                    }
                } else if (joinPowCache.result) {
                    const res = joinPowCache.result;
                    clearJoinPowCache();
                    if (!res.enabled || res.expiresAt > nowSecs + 5) {
                        return res;
                    }
                }
            }

            return await fetchAndSolvePow('join', room);
        }
