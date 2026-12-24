/* Small MQTT 3.1.1 client over WebSocket, QoS 0 only.
   Written for the study rooms: publish, subscribe, retained messages and a
   last-will so a room can tell when somebody closes the page. No dependencies. */
(function (root) {
    'use strict';

    var KEEPALIVE = 30;

    function utf8bytes(str) {
        var out = [];
        for (var i = 0; i < str.length; i++) {
            var c = str.charCodeAt(i);
            if (c < 0x80) {
                out.push(c);
            } else if (c < 0x800) {
                out.push(0xc0 | (c >> 6), 0x80 | (c & 0x3f));
            } else if (c >= 0xd800 && c <= 0xdbff && i + 1 < str.length) {
                var next = str.charCodeAt(i + 1);
                var cp = 0x10000 + ((c - 0xd800) << 10) + (next - 0xdc00);
                i += 1;
                out.push(0xf0 | (cp >> 18), 0x80 | ((cp >> 12) & 0x3f), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
            } else {
                out.push(0xe0 | (c >> 12), 0x80 | ((c >> 6) & 0x3f), 0x80 | (c & 0x3f));
            }
        }
        return out;
    }

    function utf8decode(bytes) {
        var out = '';
        var i = 0;
        while (i < bytes.length) {
            var b = bytes[i++];
            if (b < 0x80) {
                out += String.fromCharCode(b);
            } else if (b < 0xe0) {
                out += String.fromCharCode(((b & 0x1f) << 6) | (bytes[i++] & 0x3f));
            } else if (b < 0xf0) {
                out += String.fromCharCode(((b & 0x0f) << 12) | ((bytes[i++] & 0x3f) << 6) | (bytes[i++] & 0x3f));
            } else {
                var cp = ((b & 0x07) << 18) | ((bytes[i++] & 0x3f) << 12) | ((bytes[i++] & 0x3f) << 6) | (bytes[i++] & 0x3f);
                cp -= 0x10000;
                out += String.fromCharCode(0xd800 + (cp >> 10), 0xdc00 + (cp & 0x3ff));
            }
        }
        return out;
    }

    function varint(n) {
        var out = [];
        do {
            var digit = n % 128;
            n = Math.floor(n / 128);
            if (n > 0) digit = digit | 0x80;
            out.push(digit);
        } while (n > 0);
        return out;
    }

    function strBytes(str) {
        var body = utf8bytes(str);
        return [(body.length >> 8) & 0xff, body.length & 0xff].concat(body);
    }

    function frame(type, flags, body) {
        return Uint8Array.from([(type << 4) | flags].concat(varint(body.length), body));
    }

    function connectPacket(opts) {
        var body = [];
        body = body.concat(strBytes('MQTT'));
        body.push(4);                     // protocol level 3.1.1
        var flags = 0x02;                 // clean session
        if (opts.will) flags |= 0x04 | 0x20; // will flag, will retain
        body.push(flags);
        body.push((KEEPALIVE >> 8) & 0xff, KEEPALIVE & 0xff);
        body = body.concat(strBytes(opts.clientId));
        if (opts.will) {
            body = body.concat(strBytes(opts.will.topic));
            body = body.concat(strBytes(opts.will.payload));
        }
        return frame(1, 0, body);
    }

    function Client(opts) {
        this.servers = opts.servers || [];
        this.clientId = opts.clientId;
        this.will = opts.will || null;
        this.onConnect = opts.onConnect || function () {};
        this.onMessage = opts.onMessage || function () {};
        this.onStatus = opts.onStatus || function () {};
        this.ws = null;
        this.buf = new Uint8Array(0);
        this.pid = 0;
        this.pingTimer = 0;
        this.retryTimer = 0;
        this.attempt = 0;
        this.serverIndex = 0;
        this.connected = false;
        this.stopped = false;
    }

    Client.prototype.send = function (bytes) {
        if (!this.ws || this.ws.readyState !== 1) return false;
        try {
            this.ws.send(bytes);
            return true;
        } catch (e) {
            return false;
        }
    };

    Client.prototype.start = function () {
        var self = this;
        this.stopped = false;
        this.buf = new Uint8Array(0);
        var url = this.servers[this.serverIndex % this.servers.length];
        var ws;
        try {
            ws = new WebSocket(url, 'mqtt');
        } catch (e) {
            this.scheduleRetry();
            return;
        }
        ws.binaryType = 'arraybuffer';
        this.ws = ws;
        ws.onopen = function () {
            self.send(connectPacket({ clientId: self.clientId, will: self.will }));
        };
        ws.onmessage = function (event) {
            self.receive(new Uint8Array(event.data));
        };
        ws.onclose = function () {
            self.dropped();
        };
        ws.onerror = function () {
            try { ws.close(); } catch (e) { /* ignore */ }
        };
    };

    Client.prototype.dropped = function () {
        var wasConnected = this.connected;
        this.connected = false;
        clearInterval(this.pingTimer);
        this.pingTimer = 0;
        this.onStatus(wasConnected ? 'offline' : 'connecting');
        if (this.stopped) return;
        this.serverIndex += 1;
        this.scheduleRetry();
    };

    Client.prototype.scheduleRetry = function () {
        var self = this;
        clearTimeout(this.retryTimer);
        var wait = Math.min(15000, 800 * Math.pow(2, Math.min(this.attempt, 4)));
        this.attempt += 1;
        this.onStatus('connecting');
        this.retryTimer = setTimeout(function () { self.start(); }, wait);
    };

    Client.prototype.receive = function (chunk) {
        var merged = new Uint8Array(this.buf.length + chunk.length);
        merged.set(this.buf, 0);
        merged.set(chunk, this.buf.length);
        this.buf = merged;

        for (;;) {
            if (this.buf.length < 2) return;
            var multiplier = 1;
            var length = 0;
            var index = 1;
            var byte;
            do {
                if (index >= this.buf.length) return;
                byte = this.buf[index];
                index += 1;
                length += (byte & 0x7f) * multiplier;
                multiplier *= 128;
                if (multiplier > 2097152) return; // malformed packet, drop the buffer
            } while (byte & 0x80);
            var total = index + length;
            if (this.buf.length < total) return;
            var header = this.buf[0];
            var body = this.buf.subarray(index, total);
            this.buf = this.buf.slice(total);
            this.handle(header, body);
        }
    };

    Client.prototype.handle = function (header, body) {
        var type = header >> 4;
        if (type === 2) { // CONNACK
            if (body.length >= 2 && body[1] === 0) {
                var self = this;
                this.connected = true;
                this.attempt = 0;
                clearInterval(this.pingTimer);
                this.pingTimer = setInterval(function () {
                    self.send(Uint8Array.from([0xc0, 0x00]));
                }, (KEEPALIVE * 1000) / 2);
                this.onStatus('online');
                this.onConnect();
            } else {
                this.dropped();
            }
            return;
        }
        if (type === 3) { // PUBLISH
            var qos = (header >> 1) & 3;
            if (body.length < 2) return;
            var topicLength = (body[0] << 8) | body[1];
            if (body.length < 2 + topicLength) return;
            var topic = utf8decode(body.subarray(2, 2 + topicLength));
            var offset = 2 + topicLength + (qos > 0 ? 2 : 0);
            var payload = utf8decode(body.subarray(offset));
            this.onMessage(topic, payload);
            return;
        }
        // SUBACK, PINGRESP, PUBACK: nothing to do for QoS 0.
    };

    Client.prototype.subscribe = function (topic) {
        this.pid = (this.pid + 1) & 0xffff;
        return this.send(frame(8, 2, [this.pid >> 8, this.pid & 0xff].concat(strBytes(topic), [0])));
    };

    Client.prototype.publish = function (topic, payload, retain) {
        return this.send(frame(3, retain ? 1 : 0, strBytes(topic).concat(utf8bytes(payload))));
    };

    Client.prototype.stop = function () {
        this.stopped = true;
        clearTimeout(this.retryTimer);
        clearInterval(this.pingTimer);
        this.send(Uint8Array.from([0xe0, 0x00]));
        try { if (this.ws) this.ws.close(); } catch (e) { /* ignore */ }
        this.ws = null;
        this.connected = false;
    };

    var api = { Client: Client };
    if (typeof module !== 'undefined' && module.exports) module.exports = api;
    root.MqttLite = api;
})(typeof window !== 'undefined' ? window : globalThis);
