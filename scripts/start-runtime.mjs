import console from 'node:console';
import { lstatSync, readFileSync } from 'node:fs';
import process from 'node:process';
import { URL } from 'node:url';

function resolveRuntimeConnection() {
  const direct = process.env.DATABASE_URL;
  const file = process.env.RUNTIME_DATABASE_URL_FILE;

  if ((direct !== undefined) === (file !== undefined)) {
    throw new Error('Configure exactly one runtime credential source');
  }

  let value;

  if (file !== undefined) {
    const metadata = lstatSync(file);

    if (
      !metadata.isFile() ||
      (metadata.mode & 0o077) !== 0 ||
      (typeof process.getuid === 'function' && metadata.uid !== process.getuid())
    ) {
      throw new Error('Unsafe credential file');
    }

    value = readFileSync(file, 'utf8').trim();
  } else {
    value = direct;
  }

  const url = new URL(value);

  if (
    url.protocol !== 'postgresql:' ||
    url.username !== 'retail_runtime' ||
    url.pathname !== '/retail_orders' ||
    !['localhost', '127.0.0.1'].includes(url.hostname) ||
    url.port !== '55432' ||
    !url.password ||
    url.password === 'REPLACE_ME' ||
    url.search ||
    url.hash
  ) {
    throw new Error('Unauthorized runtime configuration');
  }

  return url.toString();
}

let configurationAccepted = false;

const args = process.argv.slice(2);

try {
  if (args.length > 1 || (args.length === 1 && args[0] !== '--check')) {
    throw new Error('Unsupported runtime argument');
  }

  process.env.DATABASE_URL = resolveRuntimeConnection();

  configurationAccepted = true;

  console.log(
    JSON.stringify({
      message: 'runtime_configuration_validated',
      role: 'retail_runtime',
      database: 'retail_orders',
      credentialsDisplayed: false,
    }),
  );
} catch {
  console.error(
    JSON.stringify({
      message: 'runtime_configuration_rejected',
      credentialsDisplayed: false,
    }),
  );

  process.exitCode = 1;
}

if (configurationAccepted && args[0] !== '--check') {
  await import('../dist/src/consumer.js');
}
