import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
} from "../dist/index.js";

const document = JSON.stringify({
	limit: 10,
	items: [
		{ name: "Alpha", price: 8, active: true, tags: ["x", "y"] },
		{ name: "Beta", price: 12, active: false, tags: ["z"] },
		{ name: "Gamma", price: 0, active: true, tags: [] },
		{ name: "Delta", price: null, tags: ["x"] },
		{ name: "Epsilon" },
	],
	object: { a: { x: 1 }, b: { x: 2 } },
	nums: [1, 2, 3, 4],
});

function sqlString(value) {
	return `'${value.replaceAll("'", "''")}'`;
}

function query(path) {
	return `JSON_QUERY(${sqlString(document)}, ${sqlString(path)} WITH CONDITIONAL ARRAY WRAPPER)`;
}

async function checkExpressions(cases) {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const sinks = cases.map(([expression]) =>
		tables
			.sqlQuery(`SELECT ${expression} AS value`)
			.toDataStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [expression, expected]] of cases.entries())
		assert.deepEqual(
			sinks[index].valueFrom(result)[0].value.value,
			expected,
			expression,
		);
}

test("JSON path filters combine comparisons, membership and regular expressions", async () => {
	const paths = [
		["$.items[?(@.price < $.limit)].name", '["Alpha","Gamma"]'],
		["$.items[?(@.price >= 8 && @.active == true)].name", '["Alpha"]'],
		["$.items[?(@.price > 10 || @.name == 'Gamma')].name", '["Beta","Gamma"]'],
		[
			"$.items[?(!(@.price < 10 || @.active == false))].name",
			'["Delta","Epsilon"]',
		],
		["$.items[?(@.name in ['Alpha','Beta'])].name", '["Alpha","Beta"]'],
		[
			"$.items[?(@.name nin ['Alpha','Beta'])].name",
			'["Gamma","Delta","Epsilon"]',
		],
		["$.items[?(@.name =~ /a.*/i)].name", '["Alpha"]'],
		["$.items[?(@.tags contains 'x')].name", '["Alpha","Delta"]'],
		["$.items[?(@.tags all ['x','y'])].name", '["Alpha"]'],
		["$.items[?(@.tags size 2)].name", '["Alpha"]'],
		["$.items[?(@.tags empty true)].name", '["Gamma"]'],
		["$.items[?(@.tags empty false)].name", '["Alpha","Beta","Delta"]'],
		["$.items[?(@.tags subsetof ['x','y'])].name", '["Alpha","Gamma","Delta"]'],
		["$.items[?(@.tags anyof ['x','z'])].name", '["Alpha","Beta","Delta"]'],
		["$.items[?(@.tags noneof ['x','z'])].name", '["Gamma"]'],
		["$.items[?(@.tags[0] == 'x')].name", '["Alpha","Delta"]'],
		["$.items[?(@.price == 8.0000000000000000000)].name", '["Alpha"]'],
		["$.items[?(@.price > 7.9999999999999999999)].name", '["Alpha","Beta"]'],
		["$.items[?(@.price.source == '8')].name", "[]"],
	];
	await checkExpressions(
		paths.map(([path, expected]) => [query(path), expected]),
	);
});

test("JSON path wildcards and recursive descent visit each container in order", async () => {
	const nested = sqlString('{"a":{"x":2},"b":{"x":3},"x":1}');
	await checkExpressions([
		[`JSON_QUERY(${nested}, '$.*')`, '[{"x":2},{"x":3},1]'],
		[`JSON_QUERY(${nested}, '$..x')`, "[1,2,3]"],
		[`JSON_QUERY(${nested}, '$..*')`, '[{"x":2},{"x":3},1,2,3]'],
		["JSON_VALUE('{\"n\":[-4,-2]}', '$.n.max()')", "-2.0"],
	]);
});

test("JSON paths distinguish missing values and null in strict and lax modes", async () => {
	const paths = [
		["strict $.items[?(@.price == null)].name", '["Delta"]'],
		["lax $.items[?(@.price == null)].name", '["Delta","Epsilon"]'],
		[
			"strict $.items[?(@.price != null)].name",
			'["Alpha","Beta","Gamma","Epsilon"]',
		],
		["lax $.items[?(@.price != null)].name", '["Alpha","Beta","Gamma"]'],
		["$.items[*].price", "[8,12,0,null]"],
		["$.items[*].missing", "[]"],
		["$.items[?(@.price < 0)].name", "[]"],
		["$.object['a','b']", '[{"a":{"x":1},"b":{"x":2}}]'],
		["$.object['a','missing']", '[{"a":{"x":1}}]'],
		["$.object['a','b'].x", "[1,2]"],
		["$.object[?(@.a.x == 1)]", '[{"a":{"x":1},"b":{"x":2}}]'],
		["$.items[1:3].name", '["Beta","Gamma"]'],
		["$.items[-2:].name", '["Delta","Epsilon"]'],
	];
	await checkExpressions([
		...paths.map(([path, expected]) => [query(path), expected]),
		[`JSON_EXISTS(${sqlString(document)}, '$.items[?(@.price < 0)]')`, true],
		[`JSON_EXISTS(${sqlString(document)}, '$.items[*].missing')`, true],
		[`JSON_VALUE(${sqlString(document)}, '$.nums.sum()')`, "10.0"],
		[query("$.nums.avg()"), "[2.5]"],
		[query("$.nums.min()"), "[1.0]"],
		[query("$.nums.max()"), "[4.0]"],
	]);
});
