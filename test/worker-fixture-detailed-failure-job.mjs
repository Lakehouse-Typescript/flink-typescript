/**
 * A job module whose environment factory fails with an error that has a
 * custom name, own properties, and a cause chain, so tests can check what
 * of it crosses from a worker process or a remote worker.
 */
export function createStreamExecutionEnvironment() {
	throw detailedFailure();
}

class OrderRejectedError extends Error {
	constructor(message, options) {
		super(message, options);
		this.name = "OrderRejectedError";
	}
}

export function detailedFailure() {
	const root = { reason: "inventory", items: [1, 2], at: new Date(0) };
	const lookup = new TypeError("lookup failed", { cause: root });
	lookup.errno = 5;
	const error = new OrderRejectedError("order 7 rejected", { cause: lookup });
	error.code = "E_ORDER_REJECTED";
	error.details = { orderId: 7, tags: new Set(["late"]) };
	error.retry = () => {};
	return error;
}

/** Asserts the parts of `detailedFailure()` that cross processes. */
export function assertDetailedFailure(assert, error) {
	assert.ok(error instanceof Error);
	assert.equal(error.name, "OrderRejectedError");
	assert.equal(error.message, "order 7 rejected");
	assert.match(error.stack, /OrderRejectedError: order 7 rejected/u);
	assert.equal(error.code, "E_ORDER_REJECTED");
	assert.deepEqual(error.details, { orderId: 7, tags: new Set(["late"]) });
	assert.equal("retry" in error, false, "functions do not cross");
	const lookup = error.cause;
	assert.ok(lookup instanceof Error);
	assert.equal(lookup.name, "TypeError");
	assert.equal(lookup.message, "lookup failed");
	assert.equal(lookup.errno, 5);
	assert.deepEqual(lookup.cause, {
		reason: "inventory",
		items: [1, 2],
		at: new Date(0),
	});
	assert.deepEqual(Object.keys(error).sort(), ["code", "details"]);
	return true;
}
