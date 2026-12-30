import { spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";

const require = createRequire(import.meta.url);
const root = dirname(require.resolve("@biomejs/biome/package.json"));
const cli = join(root, "bin", "biome");
const result = spawnSync(
	process.execPath,
	[cli, ...process.argv.slice(2), "--reporter=json", "--max-diagnostics=none"],
	{ encoding: "utf8", maxBuffer: 32 * 1024 * 1024 },
);
if (result.error) {
	throw result.error;
}
if (!result.stdout.trim()) {
	throw new Error(result.stderr || "Biome returned no diagnostics report.");
}
const { diagnostics } = JSON.parse(result.stdout);
let findings = 0;
for (const { category, location, message, severity } of diagnostics) {
	const { path, start } = location ?? {};
	const at = [path, start?.line, start?.column].filter(Boolean).join(":");
	if (/^(lint\/|assist\/|format$)/u.test(category)) {
		console.warn(`${at}: warning: ${message} [${category}]`);
		findings++;
	} else if (severity === "error" || severity === "fatal") {
		console.error(`${at}: ${message} [${category}]`);
		process.exitCode = 1;
	} else {
		console.warn(`${at}: ${message} [${category}]`);
	}
}
if (result.status !== 0 && !(result.status === 1 && findings > 0)) {
	console.error(result.stderr);
	process.exitCode = result.status ?? 1;
}
