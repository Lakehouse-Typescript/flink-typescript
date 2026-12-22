import assert from "node:assert/strict";
import test from "node:test";
import {
	copyProducerSubtask,
	producerSubtaskOf,
	setProducerSubtask,
} from "../dist/stream/producer-subtask.js";

test("producer metadata stays private on ordinary and sealed records", () => {
	const producer = { operatorId: 1, subtaskIndex: 2, parallelism: 4 };
	const replacement = { operatorId: 2, subtaskIndex: 0, parallelism: 2 };
	for (const record of [
		{ value: 1 },
		Object.seal({ value: 1 }),
		Object.freeze({ value: 1 }),
	]) {
		const keys = Reflect.ownKeys(record);
		assert.equal(producerSubtaskOf(record), undefined);
		setProducerSubtask(record, producer);
		assert.equal(producerSubtaskOf(record), producer);
		assert.deepEqual(Reflect.ownKeys(record), keys);
		assert.deepEqual(structuredClone(record), { value: 1 });
		const copy = { ...record };
		assert.equal(producerSubtaskOf(copy), undefined);
		copyProducerSubtask(record, copy);
		setProducerSubtask(record, replacement);
		assert.equal(producerSubtaskOf(copy), producer);
		assert.equal(producerSubtaskOf(record), replacement);
		copyProducerSubtask({}, copy);
		assert.equal(producerSubtaskOf(copy), producer);
	}
});

test("producer metadata does not invoke proxy traps", () => {
	const fail = () => {
		throw new Error("Unexpected proxy trap");
	};
	const record = new Proxy({}, { get: fail, set: fail, defineProperty: fail });
	const producer = { operatorId: 1, subtaskIndex: 0, parallelism: 2 };
	setProducerSubtask(record, producer);
	assert.equal(producerSubtaskOf(record), producer);
	const copy = {};
	copyProducerSubtask(record, copy);
	assert.equal(producerSubtaskOf(copy), producer);
});
