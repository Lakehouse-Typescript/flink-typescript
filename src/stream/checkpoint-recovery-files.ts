import { readFileSync } from "node:fs";
import {
	copyFile,
	link,
	mkdtemp,
	readdir,
	readFile,
	rm,
	writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import { contentDigest } from "./checkpoint-file-io.js";
import { deferCheckpointStream } from "./checkpoint-deferred.js";
import {
	isOwnerProcessAlive,
	ownerFileContents,
	parseProcessOwner,
} from "./process-owner.js";

/** Keeps recovery parts alive while checkpoint generations are pruned. */
export class CheckpointRecoveryFiles {
	private directory: string | undefined;
	private readonly pinned = new Set<string>();
	private closed = false;

	constructor(private readonly chunks: string) {}

	async open(root: Uint8Array, parts: readonly string[]): Promise<unknown> {
		if (this.closed) throw new Error("Checkpoint recovery files are closed");
		const state = deferCheckpointStream(root, parts, (digest) => {
			if (this.closed || !this.directory)
				throw new Error("Checkpoint recovery files are closed");
			const bytes = readFileSync(join(this.directory, digest));
			if (contentDigest(bytes) !== digest)
				throw new Error("Invalid checkpoint part digest");
			return bytes;
		});
		if (parts.length && !this.directory) {
			await this.cleanAbandoned();
			this.directory = await mkdtemp(join(this.chunks, ".restore-"));
			await writeFile(join(this.directory, ".owner"), ownerFileContents(), {
				mode: 0o600,
			});
		}
		for (const digest of parts) {
			if (this.pinned.has(digest)) continue;
			const source = join(this.chunks, `${digest}.bin`);
			const destination = join(this.directory!, digest);
			try {
				await link(source, destination);
			} catch (error) {
				const code = (error as NodeJS.ErrnoException).code;
				if (code !== "EXDEV" && code !== "EPERM" && code !== "ENOTSUP")
					throw error;
				await copyFile(source, destination);
			}
			this.pinned.add(digest);
		}
		return state;
	}

	async close(): Promise<void> {
		this.closed = true;
		if (this.directory)
			await rm(this.directory, { recursive: true, force: true });
		this.directory = undefined;
		this.pinned.clear();
	}

	private async cleanAbandoned(): Promise<void> {
		for (const name of await readdir(this.chunks)) {
			if (!name.startsWith(".restore-")) continue;
			const directory = join(this.chunks, name);
			let owner: string;
			try {
				owner = await readFile(join(directory, ".owner"), "utf8");
			} catch {
				continue;
			}
			if (!isOwnerProcessAlive(parseProcessOwner(owner)))
				await rm(directory, { recursive: true, force: true });
		}
	}
}
