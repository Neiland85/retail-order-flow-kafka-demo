import assert from 'node:assert/strict';
import console from 'node:console';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  existsSync,
  readFileSync,
  writeFileSync,
  readdirSync,
  mkdtempSync,
  mkdirSync,
  rmSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, URL } from 'node:url';

const root = fileURLToPath(new URL('../../', import.meta.url));

const protectedFiles = [
  'package.json',
  'package-lock.json',
  'docs/security/sbom/sbom-production.cdx.json',
  'docs/security/sbom/sbom-full.cdx.json',
];

const readJson = file =>
  JSON.parse(readFileSync(file, 'utf8'));

const fingerprint = file =>
  createHash('sha256')
    .update(readFileSync(file))
    .digest('hex');

const originalHashes = protectedFiles.map(
  file => fingerprint(join(root, file)),
);

const manifest = readJson(join(root, 'package.json'));
const lock = readJson(join(root, 'package-lock.json'));

assert.equal(manifest.name, 'retail-order-flow-kafka-demo');

const work = mkdtempSync(join(tmpdir(), 'retail-sbom-'));
const project = join(work, manifest.name);

function npm(args, capture = false) {
  return execFileSync('npm', args, {
    cwd: project,
    encoding: 'utf8',
    stdio: capture
      ? ['ignore', 'pipe', 'inherit']
      : 'inherit',
    maxBuffer: 16 * 1024 * 1024,
  });
}

function normalizeGraph(sbom, expected, requiredEdges) {
  assert.equal(sbom.bomFormat, 'CycloneDX');
  assert.equal(sbom.specVersion, '1.5');

  const application = sbom.metadata.component;

  assert.equal(application.name, manifest.name);
  assert.equal(application.version, manifest.version);
  assert.equal(application.type, 'application');

  const actual = sbom.components
    .map(pkg => `${pkg.name}@${pkg.version}`)
    .sort();

  assert.deepEqual(actual, expected);

  const references = new Map();

  for (const component of [application, ...sbom.components]) {
    const ref = component['bom-ref'];

    assert.ok(ref);
    assert.ok(!references.has(ref));

    references.set(
      ref,
      `${component.name}@${component.version}`,
    );
  }

  const graph = new Map();

  for (const entry of sbom.dependencies) {
    assert.ok(references.has(entry.ref));
    assert.ok(!graph.has(entry.ref));

    const targets = entry.dependsOn ?? [];

    assert.equal(new Set(targets).size, targets.length);

    for (const target of targets) {
      assert.ok(references.has(target));
    }

    graph.set(entry.ref, targets);
  }

  assert.equal(graph.size, references.size);

  const visited = new Set();
  const pending = [application['bom-ref']];

  while (pending.length) {
    const ref = pending.pop();

    if (visited.has(ref)) continue;

    visited.add(ref);
    pending.push(...graph.get(ref));
  }

  assert.equal(visited.size, references.size);

  const edges = [];

  for (const [source, targets] of graph) {
    for (const target of targets) {
      edges.push(
        `${references.get(source)} -> ${references.get(target)}`,
      );
    }
  }

  for (const edge of requiredEdges) {
    assert.ok(edges.includes(edge), `Missing edge: ${edge}`);
  }

  return edges.sort();
}


function runAdversarialControls() {
  const fixture = {
    bomFormat: 'CycloneDX',
    specVersion: '1.5',
    metadata: {
      component: {
        name: manifest.name,
        version: manifest.version,
        type: 'application',
        'bom-ref': 'fixture-root',
      },
    },
    components: [
      {
        name: 'fixture-a',
        version: '1.0.0',
        'bom-ref': 'a',
      },
      {
        name: 'fixture-b',
        version: '1.0.0',
        'bom-ref': 'b',
      },
      {
        name: 'fixture-c',
        version: '1.0.0',
        'bom-ref': 'c',
      },
    ],
    dependencies: [
      { ref: 'fixture-root', dependsOn: ['a', 'b'] },
      { ref: 'a', dependsOn: ['b'] },
      { ref: 'b', dependsOn: ['c'] },
      { ref: 'c', dependsOn: [] },
    ],
  };

  const expected = [
    'fixture-a@1.0.0',
    'fixture-b@1.0.0',
    'fixture-c@1.0.0',
  ];

  const rootIdentity = manifest.name + '@' + manifest.version;

  const required = [
    rootIdentity + ' -> fixture-a@1.0.0',
    rootIdentity + ' -> fixture-b@1.0.0',
    'fixture-a@1.0.0 -> fixture-b@1.0.0',
    'fixture-b@1.0.0 -> fixture-c@1.0.0',
  ];

  const clone = value => JSON.parse(JSON.stringify(value));
  const originalFixture = JSON.stringify(fixture);

  const baseline = normalizeGraph(
    fixture,
    expected,
    required,
  );

  assert.equal(baseline.length, 4);

  const results = [];

  function record(id, scenario, expectedResult) {
    const result = {
      id,
      scenario,
      expected: expectedResult,
      observed: expectedResult,
      status: 'PASS',
    };

    results.push(result);
    console.log(JSON.stringify(result));
  }

  record('SBOM-001', 'valid_inventory', 'ACCEPT');

  function reject(id, scenario, mutate, message) {
    const candidate = clone(fixture);

    mutate(candidate);

    assert.notEqual(
      JSON.stringify(candidate),
      originalFixture,
    );

    assert.throws(
      () => {
        const graph = normalizeGraph(
          candidate,
          expected,
          required,
        );

        assert.deepEqual(graph, baseline);
      },
      {
        code: 'ERR_ASSERTION',
        ...(message ? { message } : {}),
      },
    );

    record(id, scenario, 'REJECT');
  }

  reject('SBOM-002', 'missing_component', candidate => {
    candidate.components.pop();
  });

  reject('SBOM-003', 'modified_version', candidate => {
    candidate.components[0].version = '9.9.9';
  });

  reject('SBOM-004', 'dangling_reference', candidate => {
    candidate.dependencies[0].dependsOn.push('unknown');
  });

  reject('SBOM-005', 'unreachable_component', candidate => {
    candidate.dependencies[2].dependsOn = [];
  });

  reject('SBOM-006', 'unauthorized_component', candidate => {
    candidate.components.push({
      name: 'fixture-unauthorized',
      version: '1.0.0',
      'bom-ref': 'unauthorized',
    });

    candidate.dependencies.push({
      ref: 'unauthorized',
      dependsOn: [],
    });

    candidate.dependencies[0].dependsOn.push(
      'unauthorized',
    );
  });

  reject('SBOM-007', 'missing_required_edge', candidate => {
    candidate.dependencies[1].dependsOn = [];
  }, /Missing edge/);

  reject('SBOM-008', 'duplicate_reference', candidate => {
    candidate.components[1]['bom-ref'] = 'a';
  });

  const extraEdge = clone(fixture);

  extraEdge.dependencies[3].dependsOn.push('a');

  const extendedGraph = normalizeGraph(
    extraEdge,
    expected,
    required,
  );

  assert.equal(extendedGraph.length, 5);
  assert.notDeepEqual(extendedGraph, baseline);

  reject('SBOM-009', 'unexpected_graph_edge', candidate => {
    candidate.dependencies[3].dependsOn.push('a');
  });

  assert.equal(JSON.stringify(fixture), originalFixture);
  assert.equal(results.length, 9);

  console.log(JSON.stringify({
    checkpoint: 'sbom_adversarial_controls',
    positiveControls: 1,
    negativeControls: 8,
    passed: results.length,
    failed: 0,
    fixtureUnchanged: true,
    status: 'PASS',
  }, null, 2));
}

try {
  console.log("\n--- SBOM ADVERSARIAL CONTROLS ---");
  runAdversarialControls();

  mkdirSync(project);

  for (const file of ['package.json', 'package-lock.json']) {
    writeFileSync(
      join(project, file),
      readFileSync(join(root, file)),
    );
  }

  console.log('\n--- ISOLATED PRODUCTION INSTALL ---');

  npm([
    'ci',
    '--omit=dev',
    '--ignore-scripts',
    '--no-audit',
    '--no-fund',
  ]);

  const expectedPackages = new Map();
  const installedManifests = new Map();

  for (const [path, entry] of Object.entries(lock.packages)) {
    if (!path || entry.dev === true) continue;

    assert.match(
      path,
      /^node_modules\/(?:@[^/]+\/)?[^/]+$/,
      'Nested dependencies require an extended validator',
    );

    const name = path.slice('node_modules/'.length);
    const installedPath = join(project, path);
    const installed = readJson(
      join(installedPath, 'package.json'),
    );

    assert.equal(installed.name, name);
    assert.equal(installed.version, entry.version);
    assert.ok(!expectedPackages.has(name));

    assert.ok(
      !existsSync(join(installedPath, 'node_modules')),
      'Unexpected nested package directory',
    );

    expectedPackages.set(name, entry.version);
    installedManifests.set(name, installed);
  }

  const modules = join(project, 'node_modules');
  const physicalPackages = [];

  for (const name of readdirSync(modules)) {
    if (name.startsWith('.')) continue;

    if (name.startsWith('@')) {
      for (const child of readdirSync(join(modules, name))) {
        physicalPackages.push(`${name}/${child}`);
      }
    } else {
      physicalPackages.push(name);
    }
  }

  assert.deepEqual(
    physicalPackages.sort(),
    [...expectedPackages.keys()].sort(),
  );

  const expected = [...expectedPackages]
    .map(([name, version]) => `${name}@${version}`)
    .sort();

  const requiredEdges = [];

  for (const pkg of [manifest, ...installedManifests.values()]) {
    for (const dependency of Object.keys(pkg.dependencies ?? {})) {
      assert.ok(expectedPackages.has(dependency));

      requiredEdges.push(
        `${pkg.name}@${pkg.version} -> ` +
        `${dependency}@${expectedPackages.get(dependency)}`,
      );
    }
  }

  console.log('\n--- TEMPORARY PRODUCTION PROJECTION ---');

  delete manifest.devDependencies;
  delete lock.packages[''].devDependencies;

  for (const [path, entry] of Object.entries(lock.packages)) {
    if (entry.dev === true) {
      delete lock.packages[path];
    }
  }

  writeFileSync(
    join(project, 'package.json'),
    JSON.stringify(manifest, null, 2),
  );

  writeFileSync(
    join(project, 'package-lock.json'),
    JSON.stringify(lock, null, 2),
  );

  console.log('\n--- GENERATE PRODUCTION SBOM ---');

  const generated = JSON.parse(npm([
    'sbom',
    '--sbom-format=cyclonedx',
    '--sbom-type=application',
    '--include=dev',
    '--include=optional',
    '--include=peer',
  ], true));

  const approved = readJson(join(
    root,
    'docs/security/sbom/sbom-production.cdx.json',
  ));

  const generatedEdges = normalizeGraph(
    generated,
    expected,
    requiredEdges,
  );

  const approvedEdges = normalizeGraph(
    approved,
    expected,
    requiredEdges,
  );

  assert.deepEqual(generatedEdges, approvedEdges);

  console.log(JSON.stringify({
    checkpoint: 'automated_production_sbom_assurance',
    lockfileComponents: expected.length,
    installedComponents: physicalPackages.length,
    generatedComponents: generated.components.length,
    approvedComponents: approved.components.length,
    graphEdges: generatedEdges.length,
    requiredEdges: requiredEdges.length,
    inventoryDiscrepancies: 0,
    graphDiscrepancies: 0,
    unreachableComponents: 0,
    status: 'PASS',
  }, null, 2));
} finally {
  rmSync(work, { recursive: true, force: true });

  assert.ok(!existsSync(work));

  assert.deepEqual(
    protectedFiles.map(file => fingerprint(join(root, file))),
    originalHashes,
  );

  console.log('TEMPORARY RESOURCE CLEANUP: PASS');
  console.log('ORIGINAL ARTIFACT INTEGRITY: PASS');
}
