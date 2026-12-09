import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';

import { chmodSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';

import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { describe, it } from 'vitest';

describe('SEC-008: secure runtime configuration', () => {
  it('LP-012: accepts restricted credentials and rejects unsafe startup configurations', () => {
    const directory = mkdtempSync(join(tmpdir(), 'clarity-runtime-test-'));

    const file = join(directory, 'database-url');

    const valid = 'postgresql://retail_runtime:synthetic-only@127.0.0.1:55432/retail_orders';

    function check(environment: NodeJS.ProcessEnv, expectedExitCode: number) {
      const result = spawnSync(process.execPath, ['scripts/start-runtime.mjs', '--check'], {
        encoding: 'utf8',
        timeout: 5000,
        env: {
          PATH: process.env.PATH ?? '',
          ...environment,
        },
      });

      assert.ifError(result.error);
      assert.equal(result.status, expectedExitCode);
      assert.equal(result.signal, null);

      const output = (result.stdout ?? '') + (result.stderr ?? '');

      assert.ok(!output.includes('synthetic-only'));
      assert.ok(!output.includes('postgresql://'));

      const record = JSON.parse(output.trim());

      assert.equal(record.credentialsDisplayed, false);

      assert.equal(
        record.message,
        expectedExitCode === 0
          ? 'runtime_configuration_validated'
          : 'runtime_configuration_rejected',
      );
    }

    try {
      check({}, 1);

      check(
        {
          DATABASE_URL: valid.replace('retail_runtime', 'retail_app'),
        },
        1,
      );

      check(
        {
          DATABASE_URL: valid.replace('/retail_orders', '/retail_orders_test'),
        },
        1,
      );

      check(
        {
          DATABASE_URL: valid.replace('synthetic-only', 'REPLACE_ME'),
        },
        1,
      );

      check(
        {
          DATABASE_URL: valid + '?options=unsafe',
        },
        1,
      );

      check(
        {
          DATABASE_URL: valid,
          RUNTIME_DATABASE_URL_FILE: file,
        },
        1,
      );

      writeFileSync(file, valid + '\n', {
        flag: 'wx',
        mode: 0o600,
      });

      check(
        {
          RUNTIME_DATABASE_URL_FILE: file,
        },
        0,
      );

      check(
        {
          DATABASE_URL: valid,
        },
        0,
      );

      chmodSync(file, 0o644);

      check(
        {
          RUNTIME_DATABASE_URL_FILE: file,
        },
        1,
      );

      console.log(
        JSON.stringify({
          scenario: 'LP-012',
          acceptedConfigurations: 2,
          rejectedConfigurations: 7,
          credentialsDisplayed: false,
          status: 'PASS',
        }),
      );
    } finally {
      rmSync(directory, {
        recursive: true,
        force: true,
      });

      console.log('LP-012 RESOURCE CLEANUP: PASS');
    }
  });
});
