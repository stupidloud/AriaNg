'use strict';

// Serves the built AriaNg (dist/) and proxies aria2 RPC requests (HTTP and WebSocket).
// Proxy URL format: <PROXY_PATH>/<http|https>/<host>/<port>/<rpc interface>[?query]
//
// Only aria2 JSON-RPC traffic is proxied:
//   HTTP:      request must be a JSON-RPC call of aria2.* / system.* methods, response must be JSON
//   WebSocket: upstream handshake must succeed (101), only text and control frames are allowed
//
// Environment variables:
//   PORT                   listening port (default 8080)
//   ARIANG_RPC_PROXY_PATH  proxy path prefix, must match the value used when building AriaNg (default /rpc-proxy)
//   STATIC_DIR             directory of the built AriaNg (default ../dist)

const crypto = require('crypto');
const fs = require('fs');
const http = require('http');
const https = require('https');
const net = require('net');
const path = require('path');
const tls = require('tls');

const port = parseInt(process.env.PORT, 10) || 8080;
const proxyPath = (process.env.ARIANG_RPC_PROXY_PATH || '/rpc-proxy').replace(/\/+$/, '');
const staticDir = path.resolve(process.env.STATIC_DIR || path.join(__dirname, '..', 'dist'));

const maxMessageSize = 32 * 1024 * 1024;
const rpcMethodPattern = /^(aria2|system)\.[A-Za-z]+$/;
const allowedWebSocketOpcodes = [0x0, 0x1, 0x8, 0x9, 0xA]; // continuation, text, close, ping, pong

const mimeTypes = {
    '.html': 'text/html; charset=utf-8',
    '.js': 'application/javascript; charset=utf-8',
    '.css': 'text/css; charset=utf-8',
    '.txt': 'text/plain; charset=utf-8',
    '.json': 'application/json; charset=utf-8',
    '.png': 'image/png',
    '.ico': 'image/x-icon',
    '.svg': 'image/svg+xml',
    '.woff': 'font/woff',
    '.woff2': 'font/woff2',
    '.ttf': 'font/ttf',
    '.eot': 'application/vnd.ms-fontobject'
};

// returns {secure, host, port, path, query}, null if the url is not a proxy request, or undefined if it is invalid
const parseProxyUrl = (url) => {
    if (url.indexOf(proxyPath + '/') !== 0) {
        return null;
    }

    const match = /^\/(http|https)\/([^/]+)\/(\d{1,5})(\/[^?]*)?(\?.*)?$/.exec(url.substring(proxyPath.length));

    if (!match) {
        return undefined;
    }

    let host;

    try {
        host = decodeURIComponent(match[2]);
    } catch (e) {
        return undefined;
    }

    return {
        secure: match[1] === 'https',
        host: host.replace(/^\[(.*)\]$/, '$1'),
        port: match[3],
        path: (match[4] || '/') + (match[5] || ''),
        query: new URLSearchParams(match[5] || '')
    };
};

const getTargetHostHeader = (target) => (net.isIPv6(target.host) ? '[' + target.host + ']' : target.host) + ':' + target.port;

const sendText = (res, statusCode, text) => {
    res.writeHead(statusCode, {'Content-Type': 'text/plain; charset=utf-8'});
    res.end(text);
};

const isRpcCall = (item) => !!item && typeof item === 'object' && typeof item.method === 'string' && rpcMethodPattern.test(item.method);

const isRpcRequestBody = (body) => {
    let content;

    try {
        content = JSON.parse(body);
    } catch (e) {
        return false;
    }

    return Array.isArray(content) ? content.length > 0 && content.every(isRpcCall) : isRpcCall(content);
};

const readRequestBody = (req, callback) => {
    const chunks = [];
    let size = 0;

    req.on('data', chunk => {
        size += chunk.length;

        if (size > maxMessageSize) {
            req.destroy();
            return;
        }

        chunks.push(chunk);
    });

    req.on('end', () => callback(Buffer.concat(chunks)));
};

const forwardHttpRequest = (req, res, target, body) => {
    const headers = Object.assign({}, req.headers, {host: getTargetHostHeader(target)});
    delete headers['content-length'];
    delete headers['transfer-encoding'];

    if (body) {
        headers['content-length'] = body.length;
    }

    const upstreamReq = (target.secure ? https : http).request({
        host: target.host,
        port: target.port,
        method: req.method,
        path: target.path,
        headers: headers,
        rejectUnauthorized: false // aria2 often uses self-signed certificates
    }, upstreamRes => {
        const contentType = upstreamRes.headers['content-type'] || '';
        const contentLength = parseInt(upstreamRes.headers['content-length'], 10);

        if (contentType.indexOf('json') < 0 || contentLength > maxMessageSize) {
            upstreamRes.destroy();
            sendText(res, 502, 'Upstream response is not an aria2 JSON-RPC response');
            return;
        }

        let size = 0;

        res.writeHead(upstreamRes.statusCode, upstreamRes.headers);
        upstreamRes.on('data', chunk => {
            size += chunk.length;

            if (size > maxMessageSize) {
                upstreamRes.destroy();
                res.destroy();
                return;
            }

            res.write(chunk);
        });
        upstreamRes.on('end', () => res.end());
    });

    upstreamReq.on('error', err => {
        if (!res.headersSent) {
            sendText(res, 502, 'Cannot connect to aria2: ' + err.message);
        } else {
            res.destroy();
        }
    });

    upstreamReq.end(body);
};

const proxyHttpRequest = (req, res, target) => {
    if (req.method === 'GET') {
        if (!rpcMethodPattern.test(target.query.get('method') || '')) {
            sendText(res, 400, 'Not an aria2 JSON-RPC request');
            return;
        }

        forwardHttpRequest(req, res, target, null);
    } else if (req.method === 'POST') {
        readRequestBody(req, body => {
            if (!isRpcRequestBody(body.toString('utf8'))) {
                sendText(res, 400, 'Not an aria2 JSON-RPC request');
                return;
            }

            forwardHttpRequest(req, res, target, body);
        });
    } else {
        sendText(res, 405, 'Method Not Allowed');
    }
};

// returns a function which checks each incoming chunk of a websocket stream, returns false if a disallowed frame is found
const createWebSocketFrameChecker = () => {
    let pending = Buffer.alloc(0);
    let remaining = 0;

    return (chunk) => {
        const buf = pending.length > 0 ? Buffer.concat([pending, chunk]) : chunk;
        let offset = 0;

        while (offset < buf.length) {
            if (remaining > 0) {
                const length = Math.min(remaining, buf.length - offset);
                remaining -= length;
                offset += length;
                continue;
            }

            if (buf.length - offset < 2) {
                break;
            }

            const opcode = buf[offset] & 0x0F;
            const masked = (buf[offset + 1] & 0x80) !== 0;
            let payloadLength = buf[offset + 1] & 0x7F;
            let headerLength = 2 + (payloadLength === 126 ? 2 : (payloadLength === 127 ? 8 : 0)) + (masked ? 4 : 0);

            if (buf.length - offset < headerLength) {
                break;
            }

            if (payloadLength === 126) {
                payloadLength = buf.readUInt16BE(offset + 2);
            } else if (payloadLength === 127) {
                payloadLength = Number(buf.readBigUInt64BE(offset + 2));
            }

            if (allowedWebSocketOpcodes.indexOf(opcode) < 0 || payloadLength > maxMessageSize) {
                return false;
            }

            offset += headerLength;
            remaining = payloadLength;
        }

        pending = buf.subarray(offset);
        return true;
    };
};

const proxyWebSocket = (req, socket, head, target) => {
    const connectOptions = {host: target.host, port: target.port};
    const upstream = target.secure
        ? tls.connect(Object.assign(connectOptions, {
            servername: net.isIP(target.host) ? undefined : target.host,
            rejectUnauthorized: false // aria2 often uses self-signed certificates
        }))
        : net.connect(connectOptions);
    const checkClientFrames = createWebSocketFrameChecker();
    const checkUpstreamFrames = createWebSocketFrameChecker();
    let handshakeBuffer = Buffer.alloc(0);
    let handshakeDone = false;

    const closeAll = () => {
        upstream.destroy();
        socket.destroy();
    };

    upstream.on(target.secure ? 'secureConnect' : 'connect', () => {
        const headers = Object.assign({}, req.headers, {host: getTargetHostHeader(target)});
        let raw = 'GET ' + target.path + ' HTTP/1.1\r\n';

        for (const name of Object.keys(headers)) {
            const values = Array.isArray(headers[name]) ? headers[name] : [headers[name]];

            for (const value of values) {
                raw += name + ': ' + value + '\r\n';
            }
        }

        upstream.write(raw + '\r\n');

        if (head && head.length > 0) {
            if (!checkClientFrames(head)) {
                closeAll();
                return;
            }

            upstream.write(head);
        }
    });

    upstream.on('data', chunk => {
        if (!handshakeDone) {
            handshakeBuffer = Buffer.concat([handshakeBuffer, chunk]);
            const headerEnd = handshakeBuffer.indexOf('\r\n\r\n');

            if (headerEnd < 0) {
                if (handshakeBuffer.length > 16 * 1024) {
                    closeAll();
                }
                return;
            }

            if (!/^HTTP\/1\.1 101 /.test(handshakeBuffer.toString('latin1', 0, headerEnd))) {
                socket.end('HTTP/1.1 502 Bad Gateway\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\nUpstream is not an aria2 WebSocket RPC server');
                upstream.destroy();
                return;
            }

            handshakeDone = true;
            socket.write(handshakeBuffer.subarray(0, headerEnd + 4));
            chunk = handshakeBuffer.subarray(headerEnd + 4);
            handshakeBuffer = null;

            if (chunk.length < 1) {
                return;
            }
        }

        if (!checkUpstreamFrames(chunk)) {
            closeAll();
            return;
        }

        socket.write(chunk);
    });

    socket.on('data', chunk => {
        if (!checkClientFrames(chunk)) {
            closeAll();
            return;
        }

        upstream.write(chunk);
    });

    upstream.on('end', () => socket.end());
    socket.on('end', () => upstream.end());
    upstream.on('error', () => socket.destroy());
    socket.on('error', () => upstream.destroy());
};

// files in dist/ never change while the server is running, so they are cached in memory (compression is done by the platform edge)
const staticFileCache = new Map();

const loadStaticFile = (filePath, callback) => {
    if (staticFileCache.has(filePath)) {
        callback(null, staticFileCache.get(filePath));
        return;
    }

    fs.readFile(filePath, (err, content) => {
        if (err) {
            callback(err);
            return;
        }

        const contentType = mimeTypes[path.extname(filePath).toLowerCase()] || 'application/octet-stream';
        const file = {
            content: content,
            contentType: contentType,
            etag: '"' + crypto.createHash('sha1').update(content).digest('base64url') + '"',
            lastModified: fs.statSync(filePath).mtime.toUTCString()
        };

        staticFileCache.set(filePath, file);
        callback(null, file);
    });
};

const getCacheControl = (filePath) => {
    const relativePath = path.relative(staticDir, filePath).split(path.sep).join('/');

    // js/css file names contain a content hash or a library version
    if (/^(js|css)\//.test(relativePath)) {
        return 'public, max-age=31536000, immutable';
    }

    if (/^fonts\//.test(relativePath)) {
        return 'public, max-age=604800';
    }

    // index.html, language files, etc. must be revalidated so new versions are picked up
    return 'no-cache';
};

const serveStatic = (req, res) => {
    if (req.method !== 'GET' && req.method !== 'HEAD') {
        sendText(res, 405, 'Method Not Allowed');
        return;
    }

    let pathname;

    try {
        pathname = decodeURIComponent(req.url.split('?')[0]);
    } catch (e) {
        sendText(res, 400, 'Bad Request');
        return;
    }

    let filePath = path.join(staticDir, pathname);

    if (filePath !== staticDir && filePath.indexOf(staticDir + path.sep) !== 0) {
        sendText(res, 403, 'Forbidden');
        return;
    }

    fs.stat(filePath, (err, stats) => {
        if (!err && stats.isDirectory()) {
            filePath = path.join(filePath, 'index.html');
        }

        loadStaticFile(filePath, (loadErr, file) => {
            if (loadErr) {
                sendText(res, 404, 'Not Found');
                return;
            }

            const headers = {
                'Content-Type': file.contentType,
                'Cache-Control': getCacheControl(filePath),
                'ETag': file.etag,
                'Last-Modified': file.lastModified
            };

            const ifNoneMatch = (req.headers['if-none-match'] || '').split(',').map(tag => tag.trim().replace(/^W\//, ''));

            if (ifNoneMatch.indexOf(file.etag) >= 0) {
                res.writeHead(304, headers);
                res.end();
                return;
            }

            headers['Content-Length'] = file.content.length;
            res.writeHead(200, headers);
            res.end(req.method === 'HEAD' ? undefined : file.content);
        });
    });
};

const server = http.createServer((req, res) => {
    const target = parseProxyUrl(req.url);

    if (target === null) {
        serveStatic(req, res);
    } else if (!target) {
        sendText(res, 400, 'Invalid proxy url');
    } else {
        proxyHttpRequest(req, res, target);
    }
});

server.on('upgrade', (req, socket, head) => {
    const target = parseProxyUrl(req.url);

    if (!target) {
        socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
        return;
    }

    proxyWebSocket(req, socket, head, target);
});

server.listen(port, () => {
    console.log('AriaNg is listening on port ' + port + ', rpc proxy path: ' + proxyPath);
});
