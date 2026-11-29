const WebSocket = require('ws');

const port = process.env.PORT || 10000;
const wss = new WebSocket.Server({ port }, () => {
	console.log(`Ludo Relay Server running on port ${port}`);
});

let waitingPlayer = null;
const onlineUsers = new Map(); // normalizedUsername -> WebSocket

function normalizeName(name) {
	return String(name || '').trim().toLowerCase();
}

function sendJson(ws, payload) {
	if (ws && ws.readyState === WebSocket.OPEN) {
		ws.send(JSON.stringify(payload));
	}
}

function clearWaitingIfMatch(ws) {
	if (waitingPlayer === ws) {
		waitingPlayer = null;
	}
}

function startMatchPair(p0, p1) {
	clearWaitingIfMatch(p0);
	clearWaitingIfMatch(p1);

	p0.pendingChallengeFrom = null;
	p1.pendingChallengeFrom = null;

	p0.player_id = 0;
	p1.player_id = 1;
	p0.opponent = p1;
	p1.opponent = p0;

	const p0Name = p0.username || 'Opponent';
	const p1Name = p1.username || 'Opponent';

	sendJson(p0, {
		type: 'START_MATCH',
		player_id: 0,
		opponent_name: p1Name
	});

	sendJson(p1, {
		type: 'START_MATCH',
		player_id: 1,
		opponent_name: p0Name
	});
}

function queueRandomPlayer(ws) {
	if (waitingPlayer && waitingPlayer !== ws && waitingPlayer.readyState === WebSocket.OPEN && !waitingPlayer.opponent) {
		const player0 = waitingPlayer;
		const player1 = ws;
		waitingPlayer = null;
		startMatchPair(player0, player1);
	} else {
		waitingPlayer = ws;
		ws.player_id = 0;
		sendJson(ws, { type: 'WAITING', message: 'Searching for opponent...' });
	}
}

wss.on('connection', (ws) => {
	ws.isAlive = true;
	ws.username = null;
	ws.normalizedUsername = null;
	ws.pendingChallengeFrom = null;
	ws.opponent = null;

	ws.on('pong', () => {
		ws.isAlive = true;
	});

	ws.on('message', (message) => {
		let data = null;
		try {
			data = JSON.parse(message.toString());
		} catch (err) {
			return;
		}

		if (!data || typeof data !== 'object') {
			return;
		}

		const msgType = data.type;

		if (msgType === 'REGISTER_USER') {
			const cleanName = String(data.username || '').trim();
			const norm = normalizeName(cleanName);
			if (!norm) {
				return;
			}

			// If this socket was previously registered under another name, remove the old key
			if (ws.normalizedUsername && ws.normalizedUsername !== norm && onlineUsers.get(ws.normalizedUsername) === ws) {
				onlineUsers.delete(ws.normalizedUsername);
			}

			// Close any prior duplicate socket for the same username if it is no longer open
			const existingWs = onlineUsers.get(norm);
			if (existingWs && existingWs !== ws && existingWs.readyState !== WebSocket.OPEN) {
				onlineUsers.delete(norm);
			}

			ws.username = cleanName;
			ws.normalizedUsername = norm;
			onlineUsers.set(norm, ws);
			console.log(`Registered '${cleanName}' (${norm}). Online users:`, Array.from(onlineUsers.keys()));
			sendJson(ws, { type: 'REGISTER_OK', username: cleanName });
			return;
		}

		if (msgType === 'JOIN_RANDOM_QUEUE') {
			queueRandomPlayer(ws);
			return;
		}

		if (msgType === 'CHALLENGE_USER') {
			const targetClean = String(data.target || '').trim();
			const targetNorm = normalizeName(targetClean);
			const senderName = ws.username || 'Player';

			console.log(`Challenge from '${senderName}' to '${targetClean}' (${targetNorm}). Online users:`, Array.from(onlineUsers.keys()));

			if (!targetNorm) {
				sendJson(ws, { type: 'STATUS_MSG', message: 'Please enter a valid username.' });
				return;
			}

			if (targetNorm === ws.normalizedUsername) {
				sendJson(ws, { type: 'STATUS_MSG', message: 'You cannot challenge your own username.' });
				return;
			}

			const targetWs = onlineUsers.get(targetNorm);
			if (!targetWs || targetWs.readyState !== WebSocket.OPEN) {
				sendJson(ws, {
					type: 'STATUS_MSG',
					message: `'${targetClean}' is offline or not connected right now.`
				});
				return;
			}

			if (targetWs.opponent) {
				sendJson(ws, {
					type: 'STATUS_MSG',
					message: `'${targetClean}' is currently in a match.`
				});
				return;
			}

			targetWs.pendingChallengeFrom = ws;
			sendJson(targetWs, {
				type: 'CHALLENGE_RECEIVED',
				from: senderName
			});
			sendJson(ws, {
				type: 'STATUS_MSG',
				message: `Challenge sent to '${targetClean}'! Waiting for response...`
			});
			return;
		}

		if (msgType === 'ACCEPT_CHALLENGE') {
			const challengerWs = ws.pendingChallengeFrom;
			ws.pendingChallengeFrom = null;

			if (!challengerWs || challengerWs.readyState !== WebSocket.OPEN || challengerWs.opponent) {
				sendJson(ws, { type: 'STATUS_MSG', message: 'Challenge expired or opponent left.' });
				return;
			}

			startMatchPair(challengerWs, ws);
			return;
		}

		// Forward game packets ONLY to the opponent, NEVER echo back to the sender
		if (ws.opponent && ws.opponent.readyState === WebSocket.OPEN) {
			ws.opponent.send(message.toString());
		}
	});

	ws.on('close', () => {
		if (ws.normalizedUsername && onlineUsers.get(ws.normalizedUsername) === ws) {
			onlineUsers.delete(ws.normalizedUsername);
			console.log(`Unregistered '${ws.username}' (${ws.normalizedUsername}). Online users:`, Array.from(onlineUsers.keys()));
		}

		clearWaitingIfMatch(ws);

		if (ws.opponent) {
			sendJson(ws.opponent, { type: 'DISCONNECTED' });
			ws.opponent.opponent = null;
		}
	});
});

// Keep-alive ping every 25 seconds so Render does not drop the socket
setInterval(() => {
	wss.clients.forEach((ws) => {
		if (!ws.isAlive) {
			return ws.terminate();
		}
		ws.isAlive = false;
		ws.ping();
	});
}, 25000);
