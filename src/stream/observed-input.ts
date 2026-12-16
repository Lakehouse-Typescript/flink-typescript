/** A settled input read, including a failure from its iterator. */
export type InputOutcome<T> =
	| { readonly ok: true; readonly value: T }
	| { readonly ok: false; readonly error: unknown };

/**
 * Observes an input once while timers may wake its consumer repeatedly.
 * Listeners can leave when a timer wins without retaining another promise
 * reaction on the pending read.
 */
export class ObservedInput<T> {
	private outcome: InputOutcome<T> | undefined;
	private listener: ((outcome: InputOutcome<T>) => void) | undefined;

	constructor(input: PromiseLike<T>) {
		void input.then(
			(value) => this.settle({ ok: true, value }),
			(error: unknown) => this.settle({ ok: false, error }),
		);
	}

	listen(listener: (outcome: InputOutcome<T>) => void): () => void {
		if (this.outcome) {
			listener(this.outcome);
			return () => {};
		}
		if (this.listener) throw new Error("Input already has a waiting reader");
		this.listener = listener;
		return () => {
			if (this.listener === listener) this.listener = undefined;
		};
	}

	private settle(outcome: InputOutcome<T>): void {
		if (this.outcome) return;
		this.outcome = outcome;
		const listener = this.listener;
		this.listener = undefined;
		listener?.(outcome);
	}
}
