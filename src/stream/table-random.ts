const multiplier = 0x5deece66dn;
const addend = 0xbn;
const mask = (1n << 48n) - 1n;

export class JavaRandom {
	#seed: bigint;

	constructor(seed: number | bigint) {
		const value = typeof seed === "bigint" ? seed : BigInt(seed);
		this.#seed = (BigInt.asIntN(64, value) ^ multiplier) & mask;
	}

	#next(bits: number): number {
		this.#seed = (this.#seed * multiplier + addend) & mask;
		return Number(this.#seed >> BigInt(48 - bits));
	}

	nextDouble(): number {
		return (this.#next(26) * 2 ** 27 + this.#next(27)) / 2 ** 53;
	}

	nextInt(bound: number): number {
		if (!Number.isSafeInteger(bound) || bound <= 0 || bound > 0x7fffffff)
			throw new RangeError(
				"Random integer bound must be a positive 32-bit integer",
			);
		if ((bound & (bound - 1)) === 0)
			return Number((BigInt(bound) * BigInt(this.#next(31))) >> 31n);
		for (;;) {
			const bits = this.#next(31);
			const value = bits % bound;
			if (bits - value + bound - 1 < 0x80000000) return value;
		}
	}
}

export function randomSeed(): number {
	return Math.floor(Math.random() * 0x1_0000_0000) - 0x80000000;
}
