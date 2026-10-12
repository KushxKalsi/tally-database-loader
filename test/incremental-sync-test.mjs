// Integration test for incremental sync (MySQL / MariaDB only)
//
// Runs the utility against a separate test database and checks that
//   1. importing the same rows again does not duplicate rows of derived tables
//   2. a sync interrupted half way is repaired by the next sync
//
// Usage (from root folder of the project, Tally running with company open):
//   node test/incremental-sync-test.mjs --schema tally_test
//
// Options:
//   --schema      name of test database (mandatory, created if missing, must not be the one in config.json)
//   --rewind      how far Last AlterID is moved back to force a repeated import (default 3000)
//   --kill-at     table after which the sync is interrupted in test 2 (default trn_inventory)
//   --definition  incremental YAML definition file (default tally-export-config-incremental.yaml)
//   --dist        folder of compiled utility to be tested (default ./dist)
//
// Read test/README.md for details

import fs from 'node:fs';
import process from 'node:process';
import { spawn } from 'node:child_process';
import mysql from 'mysql2/promise';
import yaml from 'js-yaml';

// ---------------------------------------------------------------- arguments
const args = new Map();
for (let i = 2; i < process.argv.length; i += 2)
    args.set(process.argv[i].replace(/^--/, ''), process.argv[i + 1]);

const schema = args.get('schema') || '';
const rewind = parseInt(args.get('rewind') || '3000');
const killAt = args.get('kill-at') || 'trn_inventory';
const definition = args.get('definition') || 'tally-export-config-incremental.yaml';
const distFolder = args.get('dist') || './dist';

const config = JSON.parse(fs.readFileSync('./config.json', 'utf8'));

if (!/^\w+$/.test(schema)) {
    console.log('Please specify name of test database:  node test/incremental-sync-test.mjs --schema tally_test');
    process.exit(2);
}
if (schema.toLowerCase() == String(config.database.schema).toLowerCase()) {
    console.log(`"${schema}" is the database of config.json. This test moves Last AlterID back and interrupts a sync, so it must run on a separate test database`);
    process.exit(2);
}
if (String(config.database.technology).toLowerCase() != 'mysql') {
    console.log('This test supports only MySQL / MariaDB (database.technology in config.json)');
    process.exit(2);
}

// ---------------------------------------------------------------- definition
// parent (Primary) tables and derived tables linked to them are read from YAML definition
const objYAML = yaml.load(fs.readFileSync(`./${definition}`, 'utf8'));
const lstPrimaryTables = [...objYAML['master'], ...objYAML['transaction']].filter(p => p.nature == 'Primary');

// ---------------------------------------------------------------- database helpers
const conn = await mysql.createConnection({
    host: config.database.server,
    port: config.database.port || 3306,
    user: config.database.username,
    password: config.database.password,
    ssl: config.database.ssl ? { rejectUnauthorized: false } : undefined
});
await conn.query(`create database if not exists \`${schema}\``);

const tbl = (name) => `\`${schema}\`.\`${name}\``;
const query = async (sql) => (await conn.query(sql))[0];

async function getLastAlterId() {
    let retval = { master: 0, transaction: 0 };
    for (const row of await query(`select name, value from ${tbl('config')} where name like 'Last AlterID%'`)) {
        if (row.name == 'Last AlterID Master') retval.master = parseInt(row.value) || 0;
        if (row.name == 'Last AlterID Transaction') retval.transaction = parseInt(row.value) || 0;
    }
    return retval;
}

async function setLastAlterId(alterId) {
    await query(`update ${tbl('config')} set value = '${alterId.master}' where name = 'Last AlterID Master'`);
    await query(`update ${tbl('config')} set value = '${alterId.transaction}' where name = 'Last AlterID Transaction'`);
}

// AlterID of every parent row + number of derived rows for every parent row
async function takeSnapshot() {
    let parents = new Map(); // guid => alterid
    let counts = new Map(); // derived table => ( parent guid => row count )
    for (const parentTable of lstPrimaryTables) {
        for (const row of await query(`select guid, alterid from ${tbl(parentTable.name)}`))
            parents.set(row.guid, Number(row.alterid));
        for (const derived of parentTable.cascade_delete || []) {
            let tableCounts = new Map();
            for (const row of await query(`select ${derived.field} as k, count(*) as c from ${tbl(derived.table)} group by ${derived.field}`))
                tableCounts.set(row.k, Number(row.c));
            counts.set(`${derived.table}.${derived.field}`, tableCounts);
        }
    }
    return { parents, counts };
}

// compare derived row counts of parent rows which Tally did not alter in between
function compareSnapshot(before, after) {
    let retval = { checked: 0, skipped: 0, mismatches: [] };
    for (const [derivedTable, countsBefore] of before.counts) {
        let countsAfter = after.counts.get(derivedTable) || new Map();
        for (const guid of new Set([...countsBefore.keys(), ...countsAfter.keys()])) {
            if (!before.parents.has(guid) || before.parents.get(guid) !== after.parents.get(guid)) {
                retval.skipped++; //parent added / altered / deleted in Tally while test was running
                continue;
            }
            retval.checked++;
            let rowsBefore = countsBefore.get(guid) || 0;
            let rowsAfter = countsAfter.get(guid) || 0;
            if (rowsBefore != rowsAfter)
                retval.mismatches.push(`${derivedTable} of ${guid}: ${rowsBefore} rows before, ${rowsAfter} rows after`);
        }
    }
    return retval;
}

// ---------------------------------------------------------------- utility runner
// runs one on-demand incremental sync into test database. Kills it after specified table is loaded (if any)
function runSync(killAfterTable = '') {
    return new Promise((resolve) => {
        const child = spawn(process.execPath, [`${distFolder}/index.mjs`,
            '--database-schema', schema,
            '--tally-frequency', '0',
            '--tally-sync', 'incremental',
            '--tally-definition', definition
        ], { stdio: ['ignore', 'pipe', 'pipe'] });
        let output = '';
        let killed = false;
        child.stdout.on('data', (data) => {
            output += data;
            if (killAfterTable && !killed && output.includes(`syncing table ${killAfterTable}`)) {
                killed = true;
                child.kill('SIGKILL');
            }
        });
        child.stderr.on('data', (data) => output += data);
        child.on('close', () => resolve({ killed, completed: output.includes('Import completed successfully'), output }));
    });
}

async function runSyncOrStop(purpose) {
    console.log(`  running sync (${purpose}) ...`);
    let result = await runSync();
    if (!result.completed) {
        console.log(result.output.slice(-2000));
        console.log(`\nSync did not complete (${purpose}). Test cannot continue, check error-log.txt`);
        await conn.end();
        process.exit(2);
    }
}

// ---------------------------------------------------------------- checks
let lstResults = [];
function check(name, isPassed, detail = '') {
    lstResults.push({ name, isPassed });
    console.log(`  ${isPassed ? 'PASS' : 'FAIL'}  ${name}${detail ? '  [' + detail + ']' : ''}`);
}

// A parent altered in Tally while a sync is running is left for the next sync,
// so in case of mismatch one more sync is given before derived rows are judged
async function checkDerivedRows(name, snapshotBefore) {
    let result = compareSnapshot(snapshotBefore, await takeSnapshot());
    if (result.mismatches.length) {
        await runSyncOrStop('follow up, as data was altered in Tally during previous sync or rows mismatched');
        result = compareSnapshot(snapshotBefore, await takeSnapshot());
    }
    check(name, result.mismatches.length == 0, `${result.checked} compared, ${result.skipped} skipped as altered in Tally, ${result.mismatches.length} mismatch`);
    for (const line of result.mismatches.slice(0, 10))
        console.log(`        ${line}`);
}

function rewindAlterId(alterId) {
    return { master: Math.max(0, alterId.master - rewind), transaction: Math.max(0, alterId.transaction - rewind) };
}

// ---------------------------------------------------------------- test run
console.log(`Incremental sync test on database "${schema}" [${new Date().toLocaleString()}]`);

console.log('\nPreparation: bring test database up to date (first run loads everything)');
await runSyncOrStop('load / update test database');
let alterIdStart = await getLastAlterId();
console.log(`  Last AlterID  master: ${alterIdStart.master}  transaction: ${alterIdStart.transaction}`);

console.log('\nTest 1: same rows imported again');
let snapshotStart = await takeSnapshot();
await setLastAlterId(rewindAlterId(alterIdStart));
await runSyncOrStop(`Last AlterID moved back by ${rewind}`);
let alterIdAfterTest1 = await getLastAlterId();
check('Last AlterID is moved forward again', alterIdAfterTest1.master >= alterIdStart.master && alterIdAfterTest1.transaction >= alterIdStart.transaction,
    `master: ${alterIdAfterTest1.master}  transaction: ${alterIdAfterTest1.transaction}`);
await checkDerivedRows('No row of derived tables is duplicated or lost', snapshotStart);

console.log('\nTest 2: sync interrupted half way');
let snapshotBeforeInterrupt = await takeSnapshot();
let alterIdRewound = rewindAlterId(await getLastAlterId());
await setLastAlterId(alterIdRewound);
console.log(`  running sync and killing it after table ${killAt} ...`);
let interrupted = await runSync(killAt);
check(`Sync was interrupted after table ${killAt}`, interrupted.killed && !interrupted.completed);
let alterIdAfterKill = await getLastAlterId();
check('Interrupted sync did not move Last AlterID forward', alterIdAfterKill.master == alterIdRewound.master && alterIdAfterKill.transaction == alterIdRewound.transaction,
    `expected master: ${alterIdRewound.master} transaction: ${alterIdRewound.transaction}, found master: ${alterIdAfterKill.master} transaction: ${alterIdAfterKill.transaction}`);
await runSyncOrStop('next sync after interruption');
await checkDerivedRows('Next sync repaired the half loaded rows', snapshotBeforeInterrupt);

await conn.end();

let countFailed = lstResults.filter(p => !p.isPassed).length;
console.log(`\n${countFailed ? 'FAILED' : 'PASSED'}: ${lstResults.length - countFailed} of ${lstResults.length} checks passed [${new Date().toLocaleString()}]`);
process.exit(countFailed ? 1 : 0);
