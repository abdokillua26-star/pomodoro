/* Study rooms: shared timer, who is in the room, and chat.
   The room state lives on a public MQTT broker; nothing is stored there for later.
   Every call that touches the network goes through MqttLite, so swapping the
   transport for something else later means replacing that one file. */
(function () {
    'use strict';

    /* One broker only: everyone in a room has to meet on the same one, so a
       fallback would split the room in two without anybody noticing. */
    var SERVERS = ['wss://broker.emqx.io:8084/mqtt'];
    var ALPHABET = 'abcdefghjkmnpqrstuvwxyz23456789';
    var TOPIC_ROOT = 'pomo/v1/';
    var NAME_KEY = 'pomo.room.name.v1';
    var HOST_KEY = 'pomo.room.host.v1';
    var CHAT_LIMIT = 400;
    var REPLAY_LIMIT = 40;
    var PRESENCE_TTL = 60000;

    var room = null;      // { code, id, name, host }
    var client = null;
    var members = {};     // id -> { name, host, ts }
    var chat = [];        // { id, name, text, ts, sys }
    var seen = {};
    var last = null;      // newest state from the host
    var rev = 0;
    var status = 'idle';
    var heartbeat = 0;
    var pruner = 0;
    var els = {};

    function $(id) { return document.getElementById(id); }

    function readStore(store, key) {
        try { return store.getItem(key) || ''; } catch (e) { return ''; }
    }
    function writeStore(store, key, value) {
        try { store.setItem(key, value); } catch (e) { /* private mode */ }
    }
    function clearStore(store, key) {
        try { store.removeItem(key); } catch (e) { /* ignore */ }
    }

    function randomChars(count) {
        var out = '';
        var bytes = new Uint8Array(count);
        if (window.crypto && window.crypto.getRandomValues) {
            window.crypto.getRandomValues(bytes);
        } else {
            for (var i = 0; i < count; i++) bytes[i] = Math.floor(Math.random() * 256);
        }
        for (var j = 0; j < count; j++) out += ALPHABET.charAt(bytes[j] % ALPHABET.length);
        return out;
    }

    function defaultName() {
        var digits = new Uint8Array(2);
        if (window.crypto && window.crypto.getRandomValues) {
            window.crypto.getRandomValues(digits);
        } else {
            digits[0] = Math.floor(Math.random() * 256);
            digits[1] = Math.floor(Math.random() * 256);
        }
        return 'ضيف ' + String.fromCharCode(0x0660 + (digits[0] % 10)) + String.fromCharCode(0x0660 + (digits[1] % 10));
    }

    function roomLink(code) {
        return location.origin + '/r/' + code;
    }

    function codeFromUrl() {
        var path = location.pathname || '';
        var match = path.match(/\/r\/([a-z0-9]{4,12})\/?$/i);
        if (match) return match[1].toLowerCase();
        var hash = (location.hash || '').match(/room=([a-z0-9]{4,12})/i);
        if (hash) return hash[1].toLowerCase();
        var query = (location.search || '').match(/[?&]room=([a-z0-9]{4,12})/i);
        return query ? query[1].toLowerCase() : '';
    }

    function topic(suffix) {
        return TOPIC_ROOT + room.code + '/' + suffix;
    }

    /* ---------- elements ---------- */
    function collect() {
        els.section = $('roomsSection');
        els.idle = $('roomsIdle');
        els.create = $('createRoomBtn');
        els.joinCode = $('joinCode');
        els.joinBtn = $('joinRoomBtn');
        els.joinCard = $('roomsJoinCard');
        els.joinCardCode = $('joinCardCode');
        els.joinName = $('joinName');
        els.joinGo = $('joinGoBtn');
        els.joinCancel = $('joinCancelBtn');
        els.panel = $('roomsPanel');
        els.code = $('roomCodeText');
        els.copyCode = $('copyCodeBtn');
        els.copyLink = $('copyLinkBtn');
        els.share = $('shareRoomBtn');
        els.leave = $('leaveRoomBtn');
        els.status = $('roomStatus');
        els.name = $('roomName');
        els.members = $('roomMembers');
        els.chatLog = $('chatLog');
        els.chatForm = $('chatForm');
        els.chatInput = $('chatInput');
        els.chatSend = $('chatSendBtn');
        els.line = $('roomLine');
        els.tip = $('roomTip');
    }

    /* ---------- transport ---------- */
    function ensureClient() {
        if (client) return client;
        var willPayload = JSON.stringify({
            k: 'p', id: room.id, name: room.name, host: room.host, on: false, ts: Date.now()
        });
        client = new window.MqttLite.Client({
            servers: SERVERS,
            clientId: 'pomo' + room.id,
            will: { topic: topic('p/' + room.id), payload: willPayload, retain: false },
            onConnect: onConnect,
            onMessage: onMessage,
            onStatus: function (state) {
                status = state;
                renderStatus();
            }
        });
        client.start();
        return client;
    }

    function onConnect() {
        status = 'online';
        client.subscribe(TOPIC_ROOT + room.code + '/#');
        publishPresence(true);
        if (!room.host) client.publish(topic('h'), JSON.stringify({ k: 'h', id: room.id, name: room.name }), false);
        else publishState();
        renderStatus();
        renderMembers();
    }

    /* The public broker keeps no retained messages, so presence is a plain
       broadcast: whoever is in the room answers a newcomer's hello with its own
       presence, and everybody re-announces on the heartbeat. */
    function publishPresence(on) {
        if (!client) return;
        client.publish(topic('p/' + room.id), JSON.stringify({
            k: 'p', id: room.id, name: room.name, host: room.host, on: on, ts: Date.now()
        }), false);
    }

    function publishState() {
        if (!room || !room.host || !client || !client.connected) return;
        var s = window.PomoApp.getState();
        rev += 1;
        client.publish(topic('s'), JSON.stringify({
            k: 's', host: room.id, hostName: room.name, mode: s.mode, running: s.running,
            leftMs: s.leftMs, durMs: s.durMs, subject: s.subject, rev: rev, ts: Date.now(),
            finishedAt: s.finishedAt || 0, finishedMinutes: s.finishedMinutes || 0
        }), false);
    }

    /* ---------- incoming ---------- */
    function onMessage(topicName, payload) {
        if (!room) return;
        var msg;
        try { msg = JSON.parse(payload); } catch (e) { return; }
        if (!msg || !msg.k) return;

        if (msg.k === 'p') {
            onPresence(msg);
            return;
        }
        if (msg.k === 's') {
            onState(msg);
            return;
        }
        if (msg.k === 'c') {
            onChat(msg);
            return;
        }
        if (msg.k === 'h') {
            if (msg.id === room.id) return;
            publishPresence(true);
            if (room.host) onHello();
        }
    }

    function onPresence(msg) {
        if (!msg.id) return;
        var known = members[msg.id];
        if (msg.on === false) {
            if (known) {
                delete members[msg.id];
                if (msg.id !== room.id) addSystem(known.name + ' خرج من الغرفة');
            }
            renderMembers();
            renderStatus();
            return;
        }
        members[msg.id] = { name: msg.name || 'ضيف', host: !!msg.host, ts: Date.now() };
        if (!known && msg.id !== room.id) addSystem((msg.name || 'ضيف') + ' دخل الغرفة');
        renderMembers();
        renderStatus();
    }

    function onState(msg) {
        if (room.host) return;
        if (typeof msg.mode !== 'string') return;
        if (last && typeof msg.ts === 'number' && typeof last.ts === 'number' && msg.ts < last.ts) return;

        var previous = last;
        var finishedFocus = !!previous && !!msg.finishedAt && previous.finishedAt !== msg.finishedAt;
        var changedPhase = previous && previous.mode !== msg.mode;
        last = msg;

        if (finishedFocus) {
            var minutes = Math.max(1, Math.round(Number(msg.finishedMinutes) || 0));
            window.PomoApp.logShared(msg.subject || '', minutes);
            window.PomoApp.phaseAlert('break');
            addSystem('خلصت جلسة التركيز — راحة ' + Math.round((Number(msg.durMs) || 0) / 60000) + ' دقايق');
        } else if (changedPhase) {
            window.PomoApp.phaseAlert(msg.mode);
        }

        window.PomoApp.setShared({
            mode: msg.mode,
            running: !!msg.running,
            leftMs: Math.max(0, Number(msg.leftMs) || 0),
            subject: msg.subject || '',
            host: false,
            at: Date.now()
        });
        renderStatus();
    }

    function onChat(msg) {
        if (!msg.text) return;
        var key = msg.id || (msg.ts + '-' + msg.name);
        if (seen[key]) return;
        seen[key] = true;
        addChat({ id: key, name: msg.name || 'ضيف', text: msg.text, ts: msg.ts || Date.now() });
    }

    function onHello() {
        var recent = chat.filter(function (m) { return !m.sys; }).slice(-REPLAY_LIMIT);
        recent.forEach(function (m) {
            client.publish(topic('c'), JSON.stringify({
                k: 'c', id: m.id, name: m.name, text: m.text, ts: m.ts, replay: 1
            }), false);
        });
        publishState();
    }

    /* ---------- outgoing ---------- */
    function sendChat(text) {
        var clean = text.replace(/\s+/g, ' ').trim().slice(0, CHAT_LIMIT);
        if (!clean) return;
        if (!client || !client.connected) {
            addSystem('مفيش اتصال بالإنترنت دلوقتي.');
            return;
        }
        var msg = { k: 'c', id: room.id + '-' + randomChars(6), name: room.name, text: clean, ts: Date.now() };
        client.publish(topic('c'), JSON.stringify(msg), false);
        seen[msg.id] = true;
        addChat({ id: msg.id, name: room.name, text: clean, ts: msg.ts });
    }

    function renameSelf(name) {
        if (!room) return;
        var clean = name.replace(/\s+/g, ' ').trim().slice(0, 16);
        if (!clean) return;
        room.name = clean;
        writeStore(localStorage, NAME_KEY, clean);
        if (client && client.connected) publishPresence(true);
        renderMembers();
        renderStatus();
    }

    /* ---------- chat log ---------- */
    function addChat(entry) {
        chat.push(entry);
        if (chat.length > 200) chat = chat.slice(-200);
        appendChatNode(entry);
    }

    function addSystem(text) {
        var entry = { id: 'sys-' + randomChars(6), sys: true, text: text, ts: Date.now() };
        chat.push(entry);
        appendChatNode(entry);
    }

    function appendChatNode(entry) {
        if (!els.chatLog) return;
        var row = document.createElement('div');
        row.className = entry.sys ? 'pomo-msg pomo-msg--sys' : 'pomo-msg';
        if (!entry.sys) {
            var who = document.createElement('span');
            who.className = 'pomo-msg-name';
            who.textContent = entry.name;
            row.appendChild(who);
        }
        var body = document.createElement('span');
        body.textContent = entry.text;
        row.appendChild(body);
        els.chatLog.appendChild(row);
        while (els.chatLog.children.length > 120) els.chatLog.removeChild(els.chatLog.firstChild);
        els.chatLog.scrollTop = els.chatLog.scrollHeight;
    }

    /* ---------- rendering ---------- */
    function renderStatus() {
        if (!els.status) return;
        if (!room) return;
        var text;
        if (status === 'online') {
            text = room.host ? 'متصل — انت اللي بتدير المؤقت' : 'متصل';
        } else if (status === 'connecting') {
            text = 'بيحاول يتصل…';
        } else {
            text = 'مفيش اتصال. لو النت رجع هيرجع لوحده.';
        }
        if (!room.host) {
            var host = null;
            Object.keys(members).forEach(function (id) {
                if (members[id].host) host = members[id].name;
            });
            text += host ? ' — المضيف: ' + host : ' — المضيف مش في الغرفة';
        }
        els.status.textContent = text;

        if (els.line) {
            if (room.host) {
                els.line.hidden = false;
                els.line.textContent = 'غرفة ' + room.code + ' — انت المضيف';
            } else {
                els.line.hidden = false;
                els.line.textContent = 'غرفة ' + room.code + ' — المضيف بيدير المؤقت';
            }
        }
    }

    function renderMembers() {
        if (!els.members) return;
        els.members.innerHTML = '';
        var list = Object.keys(members).map(function (id) {
            return { id: id, name: members[id].name, host: members[id].host };
        });
        if (!list.some(function (m) { return m.id === room.id; })) {
            list.unshift({ id: room.id, name: room.name, host: room.host });
        }
        list.forEach(function (member) {
            var chip = document.createElement('span');
            chip.className = 'pomo-member' + (member.id === room.id ? ' is-me' : '') + (member.host ? ' is-host' : '');
            var dot = document.createElement('i');
            dot.setAttribute('aria-hidden', 'true');
            chip.appendChild(dot);
            var label = document.createElement('span');
            label.textContent = member.name + (member.id === room.id ? ' (انت)' : '');
            chip.appendChild(label);
            if (member.host) {
                var tag = document.createElement('em');
                tag.textContent = 'مضيف';
                chip.appendChild(tag);
            }
            els.members.appendChild(chip);
        });
    }

    function renderPanel() {
        if (!els.idle) return;
        var inRoom = !!room;
        els.idle.hidden = inRoom;
        els.panel.hidden = !inRoom;
        els.joinCard.hidden = true;
        if (els.tip) els.tip.hidden = inRoom;
        if (inRoom) {
            els.code.textContent = room.code;
            if (els.name) els.name.value = room.name;
            renderStatus();
            renderMembers();
        } else if (els.line) {
            els.line.hidden = true;
        }
    }

    function showJoinCard(code) {
        els.idle.hidden = true;
        els.panel.hidden = true;
        els.joinCard.hidden = false;
        els.joinCardCode.textContent = code;
        els.joinName.value = readStore(localStorage, NAME_KEY) || defaultName();
        try { els.joinName.focus(); } catch (e) { /* ignore */ }
    }

    /* ---------- lifecycle ---------- */
    function startHeartbeat() {
        stopHeartbeat();
        heartbeat = setInterval(function () {
            if (!client || !client.connected) return;
            publishPresence(true);
            if (room.host) publishState();
        }, 15000);
        pruner = setInterval(function () {
            var now = Date.now();
            var changed = false;
            Object.keys(members).forEach(function (id) {
                if (id === room.id) return;
                if (now - members[id].ts > PRESENCE_TTL) {
                    addSystem(members[id].name + ' خرج من الغرفة');
                    delete members[id];
                    changed = true;
                }
            });
            if (changed) {
                renderMembers();
                renderStatus();
            }
        }, 10000);
    }

    function stopHeartbeat() {
        clearInterval(heartbeat);
        clearInterval(pruner);
        heartbeat = 0;
        pruner = 0;
    }

    function enterRoom(code, host) {
        room = {
            code: code,
            id: randomChars(10),
            name: readStore(localStorage, NAME_KEY) || defaultName(),
            host: host
        };
        writeStore(localStorage, NAME_KEY, room.name);
        members = {};
        chat = [];
        seen = {};
        last = null;
        rev = 0;
        status = 'connecting';
        if (els.chatLog) els.chatLog.innerHTML = '';
        if (host) writeStore(sessionStorage, HOST_KEY, JSON.stringify({ code: code, id: room.id, name: room.name }));
        else clearStore(sessionStorage, HOST_KEY);
        if (history.replaceState) {
            try { history.replaceState(null, '', '/r/' + code); } catch (e) { /* file:// */ }
        }
        renderPanel();
        addSystem('انت في غرفة ' + code + '. ابعت الكود أو اللينك لأي حد يذاكر معاك.');
        ensureClient();
        startHeartbeat();
        if (!host) window.PomoApp.setShared(null);
        renderStatus();
    }

    function leaveRoom(silent) {
        if (!room) return;
        if (client) {
            var closing = client;
            if (closing.connected) publishPresence(false);
            /* give the goodbye a moment to leave before the socket closes */
            setTimeout(function () { closing.stop(); }, 250);
            client = null;
        }
        stopHeartbeat();
        var wasHost = room.host;
        room = null;
        members = {};
        chat = [];
        seen = {};
        last = null;
        status = 'idle';
        clearStore(sessionStorage, HOST_KEY);
        if (history.replaceState) {
            try { history.replaceState(null, '', '/'); } catch (e) { /* ignore */ }
        }
        window.PomoApp.setShared(null);
        if (els.chatLog) els.chatLog.innerHTML = '';
        renderPanel();
        if (!silent) addSystem('');
    }

    /* ---------- boot ---------- */
    function boot() {
        collect();
        if (!els.section || !window.MqttLite || !window.PomoApp) return;

        els.create.addEventListener('click', function () {
            enterRoom(randomChars(8), true);
        });

        els.joinBtn.addEventListener('click', function () {
            var typed = (els.joinCode.value || '').trim().toLowerCase();
            var fromLink = typed.match(/\/r\/([a-z0-9]{4,12})/);
            var code = (fromLink ? fromLink[1] : typed.replace(/[^a-z0-9]/g, '')).slice(0, 12);
            if (code.length < 6) {
                els.joinCode.focus();
                return;
            }
            enterRoom(code, false);
        });

        els.joinCode.addEventListener('keydown', function (event) {
            if (event.key === 'Enter') els.joinBtn.click();
        });

        els.joinGo.addEventListener('click', function () {
            var code = (els.joinCardCode.textContent || '').trim();
            var name = (els.joinName.value || '').trim();
            if (name) writeStore(localStorage, NAME_KEY, name);
            enterRoom(code, false);
        });

        els.joinCancel.addEventListener('click', function () {
            if (history.replaceState) {
                try { history.replaceState(null, '', '/'); } catch (e) { /* ignore */ }
            }
            renderPanel();
        });

        els.copyCode.addEventListener('click', function () {
            copyText(room.code, els.copyCode, 'اتنسخ');
        });
        els.copyLink.addEventListener('click', function () {
            copyText(roomLink(room.code), els.copyLink, 'اتنسخ');
        });
        els.share.addEventListener('click', function () {
            var text = 'تعالى نذاكر مع بعض على بومودورو: ' + roomLink(room.code);
            if (navigator.share) {
                navigator.share({ text: text, url: roomLink(room.code) }).catch(function () { /* dismissed */ });
            } else {
                copyText(text, els.share, 'اتنسخ');
            }
        });
        els.leave.addEventListener('click', function () { leaveRoom(false); });

        els.name.addEventListener('change', function () { renameSelf(els.name.value); });
        els.name.addEventListener('blur', function () { renameSelf(els.name.value); });

        els.chatForm.addEventListener('submit', function (event) {
            event.preventDefault();
            sendChat(els.chatInput.value);
            els.chatInput.value = '';
        });

        window.addEventListener('beforeunload', function () {
            if (client && client.connected && room) publishPresence(false);
        });

        document.addEventListener('visibilitychange', function () {
            if (document.visibilityState === 'visible' && room && client && client.connected) {
                publishPresence(true);
                if (room.host) publishState();
            }
        });

        var linkCode = codeFromUrl();
        if (linkCode) {
            var claim = readStore(sessionStorage, HOST_KEY);
            var mine = null;
            try { mine = claim ? JSON.parse(claim) : null; } catch (e) { mine = null; }
            if (mine && mine.code === linkCode) {
                enterRoom(linkCode, true);
            } else if (readStore(localStorage, NAME_KEY)) {
                enterRoom(linkCode, false);
            } else {
                showJoinCard(linkCode);
            }
        }
    }

    function copyText(text, button, doneLabel) {
        var finish = function () {
            var original = button.textContent;
            button.textContent = doneLabel;
            setTimeout(function () { button.textContent = original; }, 1400);
        };
        if (navigator.clipboard && navigator.clipboard.writeText) {
            navigator.clipboard.writeText(text).then(finish).catch(function () { fallbackCopy(text, finish); });
        } else {
            fallbackCopy(text, finish);
        }
    }

    function fallbackCopy(text, done) {
        var area = document.createElement('textarea');
        area.value = text;
        area.setAttribute('readonly', 'readonly');
        area.style.position = 'fixed';
        area.style.top = '-1000px';
        document.body.appendChild(area);
        area.select();
        try { document.execCommand('copy'); } catch (e) { /* ignore */ }
        document.body.removeChild(area);
        done();
    }

    /* Called by the page whenever the host's own timer changes. */
    function onLocalTimerChange() {
        if (room && room.host) publishState();
    }

    window.PomoRooms = {
        onLocalTimerChange: onLocalTimerChange,
        boot: boot
    };

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', boot);
    } else {
        boot();
    }
})();
