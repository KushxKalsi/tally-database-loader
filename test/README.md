# Incremental sync test

`incremental-sync-test.mjs` runs the utility against a **separate test database** and checks the two things that go wrong when Tally data changes while a sync is running:

1. rows of derived tables (`trn_accounting`, `trn_inventory`, `trn_bill`, `trn_batch`, ...) getting duplicated
2. rows getting lost or left half loaded when a sync is interrupted

It needs no extra tools or packages, only Node.js and what the utility already uses.

## Requirements

* Tally running with the company open (same as for a normal sync)
* MySQL / MariaDB. Other databases are not supported by this test yet
* `config.json` set up the way you normally run the utility. The test reads the database server, user and password from it, and uses its own database
* Utility compiled into `dist` folder

## How to run

From the root folder of the project:

```
node test/incremental-sync-test.mjs --schema tally_test
```

`tally_test` is the name of the test database. It is created if it does not exist. The test refuses to run on the database named in `config.json`, because it moves Last AlterID back and kills a sync on purpose.

The first run loads the whole company into the test database, so it takes as long as a full sync. Later runs reuse the data and only take a few incremental syncs.

| Option | Default | Purpose |
| --- | --- | --- |
| `--schema` | (mandatory) | test database |
| `--rewind` | `3000` | how far Last AlterID is moved back to force rows to be imported again |
| `--kill-at` | `trn_inventory` | table after which the sync is interrupted in test 2 |
| `--definition` | `tally-export-config-incremental.yaml` | YAML definition to test |
| `--dist` | `./dist` | compiled utility to test (handy to compare two builds) |

Exit code is `0` when every check passed, `1` when a check failed and `2` when the test could not run.

## What it does

**Preparation.** Runs one sync so the test database is up to date.

**Test 1: same rows imported again.**
A voucher saved in Tally while a sync is running is read by the tables pulled after it, and read again by the next sync. The test produces the same situation without needing anybody to type in Tally: it notes how many derived rows every voucher and master has, moves `Last AlterID Master` / `Last AlterID Transaction` in `config` table back by 3000, and runs a sync. Everything altered in that range is imported a second time.

* Check: Last AlterID is moved forward again
* Check: every voucher / master has the same number of rows in every derived table as before

**Test 2: sync interrupted half way.**
Moves Last AlterID back again, starts a sync and kills the process right after `trn_inventory` is loaded (like a power cut, Tally closing or database going down). Then runs a normal sync.

* Check: the interrupted sync did not move Last AlterID forward (otherwise the rows it did not load are never loaded)
* Check: after the next sync every voucher / master has the same number of derived rows as before the interruption

Parent and derived tables are taken from `cascade_delete` of the YAML definition, so new tables are covered without changing the test.

Vouchers and masters which somebody alters in Tally while the test runs are skipped (their AlterID changes, so their rows are expected to change). If a mismatch is found, one more sync is run before judging, because data altered during a sync is picked up by the next one.

## What the output looks like

On this branch (company with about 24,700 vouchers, MariaDB 11.8):

```
Test 1: same rows imported again
  PASS  Last AlterID is moved forward again  [master: 760340  transaction: 1507607]
  PASS  No row of derived tables is duplicated or lost  [118924 compared, 0 skipped as altered in Tally, 0 mismatch]

Test 2: sync interrupted half way
  PASS  Sync was interrupted after table trn_inventory
  PASS  Interrupted sync did not move Last AlterID forward  [expected master: 757340 transaction: 1504607, found master: 757340 transaction: 1504607]
  PASS  Next sync repaired the half loaded rows  [118924 compared, 0 skipped as altered in Tally, 0 mismatch]

PASSED: 5 of 5 checks passed
```

Same test database with `src/tally.mts` and `src/index.mts` of release 1.0.44 (compiled into another folder and passed with `--dist`):

```
Test 1: same rows imported again
  PASS  Last AlterID is moved forward again  [master: 760340  transaction: 1507607]
  FAIL  No row of derived tables is duplicated or lost  [118917 compared, 17 skipped as altered in Tally, 7333 mismatch]
        mst_gst_effective_rate._item of 7e865f18-...-0000bce6: 1 rows before, 2 rows after
        ...

Test 2: sync interrupted half way
  PASS  Sync was interrupted after table trn_inventory
  FAIL  Interrupted sync did not move Last AlterID forward  [expected master: 757341 transaction: 1504609, found master: 760342 transaction: 1507614]
  FAIL  Next sync repaired the half loaded rows  [118859 compared, 80 skipped as altered in Tally, 4467 mismatch]

FAILED: 2 of 5 checks passed
```

Note: that second run still used `database.mts` of this branch (`INSERT IGNORE`), because release 1.0.44 as it is stops on the first row whose text is longer than its column with our data.

## Checking the real thing by hand

Test 1 imitates the effect of data changing during a sync. To see the real case:

1. Start a sync on a company with enough vouchers that it takes a minute or more
2. While it is running, create or alter a voucher having inventory and bill allocations in Tally
3. Let the sync finish, then run one more sync
4. Count the rows of that voucher:

```sql
select 'trn_accounting' tbl, count(*) from trn_accounting where guid = '<guid of voucher>'
union all select 'trn_inventory', count(*) from trn_inventory where guid = '<guid of voucher>'
union all select 'trn_bill', count(*) from trn_bill where guid = '<guid of voucher>'
union all select 'trn_batch', count(*) from trn_batch where guid = '<guid of voucher>';
```

The counts must match what the voucher has in Tally. Doubled counts mean the voucher was imported twice.

To check a whole database which has been syncing for some days, load the same company into a second empty database and compare row counts per voucher between the two. Any voucher with the same AlterID in both databases must have the same number of rows in every derived table.

## Limits

* MySQL / MariaDB with `loadmethod: insert` is what this was written and run on
* It checks number of rows per voucher / master, not the value of every column
* It needs a real Tally with real data. It is an integration test, not a unit test
