import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import test from "node:test";
import { RelayAdmission } from "../dist/stream/remote-worker.js";

test("relay registration failures are bounded by address and time", () => {
	const now = Date.now;
	let time = 1_000;
	Date.now = () => time;
	try {
		const admission = new RelayAdmission(32);
		const sockets = Array.from({ length: 11 }, (_, index) => {
			const socket = new EventEmitter();
			socket.remoteAddress = `192.0.2.${index + 1}`;
			socket.destroy = () => socket.emit("close");
			admission.admit(socket);
			return socket;
		});
		for (let index = 0; index < 20; index++)
			admission.recordFailedRegistration(sockets[0]);
		assert.equal(admission.canRegister(sockets[0]), false);
		assert.equal(admission.canRegister(sockets[1]), true);
		for (let address = 1; address < 10; address++)
			for (let index = 0; index < 20; index++)
				admission.recordFailedRegistration(sockets[address]);
		assert.equal(admission.canRegister(sockets[10]), false);
		time += 60_000;
		assert.equal(admission.canRegister(sockets[0]), true);
		assert.equal(admission.canRegister(sockets[10]), true);
	} finally {
		Date.now = now;
	}
});
