'use strict';

const assert = require('assert');
const http = require('http');
const { WebSocket } = require('ws');
const { createListenTogetherServer } = require('./server');

function connectClient(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const queue = [];
    const waiters = [];

    ws.on('message', (data, isBinary) => {
      assert.strictEqual(isBinary, false, 'Server must only send text JSON frames');
      const msg = JSON.parse(data.toString('utf8'));
      const idx = waiters.findIndex((w) => w.predicate(msg));
      if (idx !== -1) {
        const [waiter] = waiters.splice(idx, 1);
        clearTimeout(waiter.timer);
        waiter.resolve(msg);
      } else {
        queue.push(msg);
      }
    });

    ws.nextMessage = (predicate = () => true, timeoutMs = 3000) => {
      const idx = queue.findIndex(predicate);
      if (idx !== -1) {
        return Promise.resolve(queue.splice(idx, 1)[0]);
      }
      return new Promise((res, rej) => {
        const timer = setTimeout(() => {
          const wIdx = waiters.indexOf(entry);
          if (wIdx !== -1) waiters.splice(wIdx, 1);
          rej(new Error('Timed out waiting for message'));
        }, timeoutMs);
        const entry = { predicate, resolve: res, timer };
        waiters.push(entry);
      });
    };

    ws.sendMsg = (type, payload = null) => {
      ws.send(JSON.stringify({ type, payload }));
    };

    ws.once('open', () => resolve(ws));
    ws.once('error', reject);
  });
}

function getHealthz(port) {
  return new Promise((resolve, reject) => {
    http.get(`http://127.0.0.1:${port}/healthz`, (res) => {
      let body = '';
      res.on('data', (chunk) => (body += chunk));
      res.on('end', () => resolve({ status: res.statusCode, body }));
    }).on('error', reject);
  });
}

async function run() {
  const { httpServer, close } = createListenTogetherServer({ gracePeriodMs: 5000 });
  await new Promise((resolve) => httpServer.listen(0, '127.0.0.1', resolve));
  const { port } = httpServer.address();
  const wsUrl = `ws://127.0.0.1:${port}/`;
  console.log(`Test server started on port ${port}`);

  try {
    // 1. Health check
    const health = await getHealthz(port);
    assert.strictEqual(health.status, 200);
    assert.strictEqual(health.body, 'ok');
    console.log('PASS: GET /healthz -> 200 ok');

    // 2. Host creates room
    const host = await connectClient(wsUrl);
    host.sendMsg('create_room', { username: 'HostUser', avatar_index: 1 });
    const created = await host.nextMessage((m) => m.type === 'room_created');
    assert.ok(created.payload.room_code);
    assert.ok(created.payload.user_id);
    assert.ok(created.payload.session_token);
    const { room_code: roomCode, user_id: hostId } = created.payload;
    console.log(`PASS: create_room -> room_created (${roomCode})`);

    // 3. Guest joins room -> host approves -> guest receives join_approved, host receives user_joined
    const guest = await connectClient(wsUrl);
    guest.sendMsg('join_room', { room_code: roomCode.toLowerCase(), username: 'GuestUser', avatar_index: 2 });
    const joinReq = await host.nextMessage((m) => m.type === 'join_request');
    assert.strictEqual(joinReq.payload.username, 'GuestUser');
    console.log('PASS: join_room -> join_request received by host');

    host.sendMsg('approve_join', { user_id: joinReq.payload.user_id });
    const [approved, userJoined] = await Promise.all([
      guest.nextMessage((m) => m.type === 'join_approved'),
      host.nextMessage((m) => m.type === 'user_joined'),
    ]);
    assert.strictEqual(approved.payload.room_code, roomCode);
    assert.strictEqual(approved.payload.state.host_id, hostId);
    assert.strictEqual(userJoined.payload.user_id, approved.payload.user_id);
    const guestSessionToken = approved.payload.session_token;
    console.log('PASS: approve_join -> join_approved & user_joined');

    // 4. Host sends playback_action -> guest receives sync_playback with server_time
    host.sendMsg('playback_action', {
      action: 'change_track',
      track_info: {
        id: 'track_123',
        title: 'Test Song',
        artist: 'Test Artist',
        duration: 180000,
      },
    });
    const syncPlayback = await guest.nextMessage((m) => m.type === 'sync_playback');
    assert.strictEqual(syncPlayback.payload.action, 'change_track');
    assert.strictEqual(syncPlayback.payload.track_info.id, 'track_123');
    assert.strictEqual(typeof syncPlayback.payload.server_time, 'number');
    console.log(`PASS: playback_action -> sync_playback with server_time=${syncPlayback.payload.server_time}`);

    // 5. Buffer protocol: host buffer_ready -> buffer_wait, guest buffer_ready -> buffer_complete
    host.sendMsg('buffer_ready', { track_id: 'track_123' });
    const bufferWait = await guest.nextMessage((m) => m.type === 'buffer_wait');
    assert.strictEqual(bufferWait.payload.track_id, 'track_123');
    assert.deepStrictEqual(bufferWait.payload.waiting_for, [approved.payload.user_id]);
    console.log('PASS: buffer_ready (1/2) -> buffer_wait');

    guest.sendMsg('buffer_ready', { track_id: 'track_123' });
    const [hostBufDone, guestBufDone] = await Promise.all([
      host.nextMessage((m) => m.type === 'buffer_complete'),
      guest.nextMessage((m) => m.type === 'buffer_complete'),
    ]);
    assert.strictEqual(hostBufDone.payload.track_id, 'track_123');
    assert.strictEqual(guestBufDone.payload.track_id, 'track_123');
    console.log('PASS: buffer_ready (2/2) -> buffer_complete to all');

    // 6. Disconnect + reconnect with session_token
    guest.close();
    const userDisconnected = await host.nextMessage((m) => m.type === 'user_disconnected');
    assert.strictEqual(userDisconnected.payload.user_id, approved.payload.user_id);
    console.log('PASS: disconnect -> user_disconnected to host');

    const guestReconnectedWs = await connectClient(wsUrl);
    guestReconnectedWs.sendMsg('reconnect', { session_token: guestSessionToken });
    const [reconnected, userReconnected] = await Promise.all([
      guestReconnectedWs.nextMessage((m) => m.type === 'reconnected'),
      host.nextMessage((m) => m.type === 'user_reconnected'),
    ]);
    assert.strictEqual(reconnected.payload.room_code, roomCode);
    assert.strictEqual(reconnected.payload.is_host, false);
    assert.strictEqual(reconnected.payload.state.current_track.id, 'track_123');
    assert.strictEqual(userReconnected.payload.user_id, approved.payload.user_id);
    console.log('PASS: reconnect -> reconnected & user_reconnected');

    host.close();
    guestReconnectedWs.close();
    console.log('ALL TESTS PASSED');
  } finally {
    await close();
  }
}

run().catch((err) => {
  console.error('TEST FAILED:', err);
  process.exit(1);
});
