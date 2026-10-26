// Copyright (C) 2026 ScyllaDB SPDX-License-Identifier: Apache-2.0
const assert = require('node:assert/strict');
const {readFileSync, mkdtempSync, mkdirSync, writeFileSync, rmSync} = require('node:fs');
const {tmpdir} = require('node:os');
const {spawnSync} = require('node:child_process');
const {createRequire} = require('node:module');
const {join} = require('node:path');
const {test} = require('node:test');
const yaml = require('js-yaml');
const guard = require('../scripts/release-notes-guard.cjs');
const workflowRequire = createRequire(join(__dirname, '../../package.json'));

const repo = {owner: 'scylladb', repo: 'gocql'};
const label = 'omit-from-release-notes';
const file = (filename, extra = {}) => ({filename, status: 'modified', ...extra});
const workflowText = readFileSync(join(__dirname, '../workflows/label-release-notes.yml'), 'utf8');
const workflow = yaml.load(workflowText);
const steps = workflow.jobs.classify.steps;
const scripts = steps.filter(step => step.with?.script).map(step => step.with.script);
const collectScript = steps.find(step => step.id === 'guard').with.script;
const confirmScript = steps.find(step => step.id === 'target').with.script;
const verifyScript = steps.at(-1).with.script;
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;

function fixture(options = {}) {
  const files = options.files ?? [file('README.md')];
  const labels = new Set(options.labels ?? ['unrelated']);
  const calls = [];
  let gets = 0;
  let listings = 0;
  const initial = {number: 20, head: {sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'}, base: {sha: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'}, changed_files: files.length};
  const github = {rest: {pulls: {
    get: async params => {
      assert.deepEqual(params, {...repo, pull_number: 20});
      calls.push('get');
      gets++;
      if (options.failGetAt === gets) throw new Error('PR lookup unavailable');
      return {data: {...initial, ...options.revisions?.[gets - 1]}};
    },
    listFiles: () => {}
  }, issues: {
    listLabelsOnIssue: () => {},
    removeLabel: async params => {
      assert.deepEqual(params, {...repo, issue_number: 20, name: label});
      calls.push('remove');
      if (options.cleanupFailure) throw new Error('Removal unavailable');
      // GitHub looks up the logical label without case sensitivity while
      // preserving its stored spelling in returned metadata.
      const actual = [...labels].find(name => name.toLowerCase() === label);
      if (actual === undefined) throw {status: 404};
      labels.delete(actual);
    }
  }}, paginate: async (method, params) => {
    assert.equal(params.per_page, 100);
    if (method === github.rest.pulls.listFiles) {
      assert.deepEqual(params, {...repo, pull_number: 20, per_page: 100});
      calls.push('files');
      if (options.fileFailure) throw new Error('File listing unavailable');
      return options.listings?.[listings++] ?? files;
    }
    assert.equal(method, github.rest.issues.listLabelsOnIssue);
    assert.deepEqual(params, {...repo, issue_number: 20, per_page: 100});
    calls.push('labels');
    if (options.labelFailure) throw new Error('Labels unavailable');
    return options.labelMetadata ?? [...labels].map(name => ({name}));
  }};
  return {github, labels, calls};
}

async function adapter(f, hash, overrides = {}, load = workflowRequire, eventName = 'workflow_dispatch') {
  const env = {PR_NUMBER: '20', CONFIRMED_PR: 'true', TARGET_OUTCOME: 'success',
    CHECKOUT_OUTCOME: 'success', INSTALL_OUTCOME: 'success',
    GUARD_OUTCOME: 'success', LABELER_OUTCOME: 'success', UNSAFE_RENAME: 'false',
    SNAPSHOT_HASH: hash, ...overrides};
  const logs = [];
  const run = new AsyncFunction('github', 'context', 'core', 'require', 'process', verifyScript);
  let error;
  try {
    await run(f.github, {repo, eventName}, {info: text => logs.push(text), error: text => logs.push(text)},
      load, {env});
  } catch (caught) { error = caught; }
  return {error, logs};
}

test('canonical policy matches mixed support files and keeps runtime or unknown paths visible', async () => {
  const files = ['README.md', 'CONTRIBUTING.md', 'RELEASING.md', 'docs/source/guide.md',
    'docs/Makefile', 'docs/pyproject.toml', 'docs/uv.lock', 'testdata/pki/ca.pem',
    'conn_test.go', 'lz4/lz4_test.go', 'tests/bench/go.mod', 'tests/serialization/helper.go',
    '.github/workflows/build.yml', '.github/assets/logo.svg', '.github/issue_template.md',
    '.github/dependabot.yml', '.gitignore', 'codecov.yml', 'integration.sh'].map(name => file(name));
  assert.equal((await guard.snapshot(fixture({files}).github, repo, 20)).omit, true);
  for (const name of ['conn.go', 'go.mod', 'go.sum', 'lz4/go.mod', 'lz4/go.sum', 'Makefile',
    'ci/release/main.go', 'internal/tests/utils.go', 'internal/tests/utils_test_helper.go',
    'dialer/recorder.go', 'LICENSE', 'unknown.txt', '.github/release.yml',
    '.github/workflows/release.yml', '.github/labeler.yml', '.github/package.json',
    '.github/scripts/release-notes-guard.cjs', '.github/tests/release-notes-guard.test.cjs',
    '.github/workflows/label-release-notes.yml', '.github/workflows/unknown.yml']) {
    const current = await guard.snapshot(fixture({files: [...files, file(name)]}).github, repo, 20);
    assert.equal(current.omit, false, name);
  }
});

test('queue bootstrap keeps the deployment PR visible using only trusted-base files', async () => {
  const tooling = steps.find(step => step.id === 'tooling');
  const directory = mkdtempSync(join(tmpdir(), 'gocql-labeler-'));
  try {
    const output = join(directory, 'output');
    const probe = event => {
      writeFileSync(output, '');
      const run = spawnSync('bash', ['-e', '-c', tooling.run], {
        cwd: directory, env: {...process.env, EVENT_NAME: event, GITHUB_OUTPUT: output}
      });
      assert.ifError(run.error);
      assert.equal(run.status, 0);
      return readFileSync(output, 'utf8').trim();
    };
    assert.equal(probe('merge_group'), 'bootstrap=true');
    assert.equal(probe('workflow_dispatch'), 'bootstrap=false');
    mkdirSync(join(directory, '.github/scripts'), {recursive: true});
    writeFileSync(join(directory, '.github/scripts/release-notes-guard.cjs'), '');
    assert.equal(probe('merge_group'), 'bootstrap=false');
  } finally {
    rmSync(directory, {recursive: true, force: true});
  }
  for (const id of ['install', 'guard']) {
    assert.equal(steps.find(step => step.id === id).if,
      "success() && steps.tooling.outputs.bootstrap == 'false'");
  }
  const states = {target: {outcome: 'success', outputs: {'confirmed-pr': 'true'}},
    checkout: {outcome: 'success'}, tooling: {outcome: 'success', outputs: {bootstrap: 'true'}},
    install: {outcome: 'skipped'}, guard: {outcome: 'skipped'}, labeler: {outcome: 'skipped'}};
  const environment = finalizerEnvironment(states);
  const noHelper = () => {throw new Error('Must not load queue candidate tooling');};
  const f = fixture({labels: [label, 'unrelated']});
  const result = await adapter(f, '', environment, noHelper, 'merge_group');
  assert.ifError(result.error);
  assert.deepEqual([...f.labels], ['unrelated']);
  assert.deepEqual(f.calls, ['remove', 'labels']);
  for (const options of [{cleanupFailure: true}, {labelFailure: true}, {labelMetadata: [{name: label}]}]) {
    const failure = await adapter(fixture(options), '', environment, noHelper, 'merge_group');
    assert.ok(failure.error);
  }
  const ordinary = await adapter(fixture(), '', environment, noHelper);
  assert.match(ordinary.error.message, /predecessor failed/);
});

test('renames use the actual canonical policy for both prior and current paths', async () => {
  for (const [previous, omit] of [['README.md', true], ['conn.go', false], ['unknown', false]]) {
    const current = await guard.snapshot(fixture({files: [file('docs/source/releasing.md', {
      status: 'renamed', previous_filename: previous})]}).github, repo, 20);
    assert.equal(current.omit, omit);
    assert.equal(current.unsafeRename, !omit);
  }
});

test('support-to-runtime renames remain visible without skipping the stock action', async () => {
  const current = await guard.snapshot(fixture({files: [file('conn.go', {
    status: 'renamed', previous_filename: 'conn_test.go'})]}).github, repo, 20);
  assert.equal(current.omit, false);
  assert.equal(current.unsafeRename, false);
});

test('unsupported config shapes fail instead of approximating a second policy', () => {
  for (const source of ['{}', 'omit-from-release-notes: []',
    'omit-from-release-notes: [{head-branch: [main]}]',
    'omit-from-release-notes: [{changed-files: [{any-glob-to-any-file: ["**"]}]}]',
    'omit-from-release-notes: [{changed-files: [{all-globs-to-all-files: []}]}]',
    'other-label: [{changed-files: [{all-globs-to-all-files: ["**"]}]}]']) {
    assert.throws(() => guard.policy(source), /Unsupported labeler configuration/);
  }
});

test('PR input rejects malformed, ambiguous and unsafe numbers', () => {
  assert.equal(guard.parseNumber('20'), 20);
  for (const value of ['', '0', '-1', '01', '1.0', '1e2', ' 20', '20\n',
    '20,21', '${{ arbitrary }}', '9007199254740992', undefined, 20]) {
    assert.throws(() => guard.parseNumber(value), /canonical positive safe PR number/);
  }
});

test('pagination requests full metadata and accepts a complete listing beyond one page', async () => {
  const f = fixture({files: Array.from({length: 105}, (_, i) => file(`tests/fixture-${i}.go`))});
  const snapshot = await guard.snapshot(f.github, repo, 20);
  assert.equal(snapshot.count, 105);
  assert.equal(snapshot.omit, true);
  assert.match(snapshot.hash, /^[0-9a-f]{64}$/);
  assert.deepEqual(f.calls, ['get', 'files', 'get']);
});

test('zero, incomplete, truncated, duplicate and invalid file evidence fail visibly', async () => {
  const cases = [
    {files: []},
    {revisions: [{changed_files: 2}, {changed_files: 2}]},
    {files: [file('README.md'), file('README.md')]},
    {files: [file('README.md', {status: 'renamed'})]},
    {files: [file('README.md', {status: undefined})]},
    {files: [file('README.md', {previous_filename: ''})]},
    {files: [file('README.md')], listings: [[]]}
  ];
  for (const options of cases) await assert.rejects(guard.snapshot(fixture(options).github, repo, 20));
});

test('head, base and count changes during collection are rejected', async () => {
  for (const changed of [{head: {sha: 'cccccccccccccccccccccccccccccccccccccccc'}}, {base: {sha: 'cccccccccccccccccccccccccccccccccccccccc'}}, {changed_files: 2}]) {
    const f = fixture({revisions: [{}, changed]});
    await assert.rejects(guard.snapshot(f.github, repo, 20), /revisions changed/);
  }
});

test('missing, empty or malformed PR revision metadata cannot establish a snapshot', async () => {
  for (const revision of [
    {head: null}, {head: {sha: ''}}, {head: {sha: 'head'}},
    {base: {}}, {base: {sha: 'z'.repeat(40)}},
    {head: {sha: ['a'.repeat(40)]}}, {base: {sha: ['b'.repeat(40)]}},
    {changed_files: -1}, {changed_files: 1.5}, {changed_files: '1'}, {number: 21}
  ]) {
    await assert.rejects(guard.snapshot(fixture({revisions: [revision, revision]}).github, repo, 20));
  }
});

test('verification detects before/after revisions and filename, status or prior-path changes', async () => {
  const original = await guard.snapshot(fixture().github, repo, 20);
  for (const options of [
    {revisions: [{head: {sha: 'cccccccccccccccccccccccccccccccccccccccc'}}, {head: {sha: 'cccccccccccccccccccccccccccccccccccccccc'}}]},
    {revisions: [{base: {sha: 'cccccccccccccccccccccccccccccccccccccccc'}}, {base: {sha: 'cccccccccccccccccccccccccccccccccccccccc'}}]},
    {files: [file('docs/source/new.md')]},
    {files: [file('README.md', {status: 'added'})]},
    {files: [file('README.md', {status: 'renamed', previous_filename: 'docs/source/old.md'})]}
  ]) {
    await assert.rejects(guard.verify(fixture(options).github, repo, 20, original.hash), /snapshot changed/);
  }
  const f = fixture({labels: [label], revisions: [{}, {}, {head: {sha: 'cccccccccccccccccccccccccccccccccccccccc'}}]});
  await assert.rejects(guard.verify(f.github, repo, 20, original.hash), /revisions changed during label/);
});

test('lookup, listing and actual-label lookup failures propagate', async () => {
  await assert.rejects(guard.snapshot(fixture({failGetAt: 1}).github, repo, 20), /lookup unavailable/);
  await assert.rejects(guard.snapshot(fixture({failGetAt: 2}).github, repo, 20), /lookup unavailable/);
  await assert.rejects(guard.snapshot(fixture({fileFailure: true}).github, repo, 20), /listing unavailable/);
  const original = await guard.snapshot(fixture().github, repo, 20);
  await assert.rejects(guard.verify(fixture({labelFailure: true}).github, repo, 20, original.hash), /Labels unavailable/);
});

test('actual-label verification catches stale state after internal action skip', async () => {
  for (const [files, labels] of [[[file('README.md')], []], [[file('cluster.go')], [label]]]) {
    const f = fixture({files, labels: [...labels, 'unrelated']});
    const original = await guard.snapshot(f.github, repo, 20);
    const {error} = await adapter(f, original.hash);
    assert.match(error.message, /Actual omission label/);
    assert.equal(f.labels.has(label), false);
    assert.equal(f.labels.has('unrelated'), true);
    assert.equal(f.calls.filter(call => call === 'remove').length, 1);
  }
});

test('failed final snapshot, lookup or label retrieval attempts cleanup', async () => {
  const original = await guard.snapshot(fixture().github, repo, 20);
  for (const options of [{files: [file('docs/source/changed.md')]}, {failGetAt: 1},
    {fileFailure: true}, {labelFailure: true}]) {
    const f = fixture({...options, labels: [label, 'unrelated']});
    const {error} = await adapter(f, original.hash);
    assert.ok(error);
    assert.deepEqual([...f.labels], ['unrelated']);
    assert.equal(f.calls.filter(call => call === 'remove').length, 1);
  }
});

test('successful verification checks actual labels and preserves unrelated labels', async () => {
  for (const [files, labels] of [[[file('README.md')], [label]], [[file('cluster.go')], []]]) {
    const f = fixture({files, labels: [...labels, 'unrelated']});
    const original = await guard.snapshot(f.github, repo, 20);
    const {error, logs} = await adapter(f, original.hash);
    assert.ifError(error);
    assert.match(logs[0], /Verified head=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa base=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb count=1 snapshot=.*actual label checked/);
    assert.equal(f.labels.has('unrelated'), true);
    assert.ok(!f.calls.includes('remove'));
  }
});

test('actual logical marker identity preserves support omissions and rejects runtime omissions regardless of casing', async () => {
  const marker = 'Omit-from-release-notes';
  const other = 'OMIT-FROM-RELEASE-NOTES-extra';
  const prefix = 'prefix-omit-from-release-notes';
  for (const [name, omit] of [['README.md', true], ['conn.go', false]]) {
    const f = fixture({files: [file(name)], labels: [marker, other, prefix, 'unrelated']});
    const original = await guard.snapshot(f.github, repo, 20);
    const {error} = await adapter(f, original.hash);
    if (omit) {
      assert.ifError(error);
      assert.equal(f.labels.has(marker), true);
      assert.ok(!f.calls.includes('remove'));
    } else {
      assert.match(error.message, /Actual omission label/);
      assert.equal(f.labels.has(marker), false);
      assert.equal(f.calls.filter(call => call === 'remove').length, 1);
    }
    assert.equal(f.labels.has(other), true);
    assert.equal(f.labels.has(prefix), true);
    assert.equal(f.labels.has('unrelated'), true);
  }
});

test('invalid actual-label metadata fails verification and attempts canonical cleanup', async () => {
  const original = await guard.snapshot(fixture().github, repo, 20);
  for (const item of [null, {}, {name: 42}, {name: ''}]) {
    const f = fixture({labels: [label, 'unrelated'], labelMetadata: [item]});
    const {error} = await adapter(f, original.hash);
    assert.match(error.message, /Invalid label metadata/);
    assert.deepEqual([...f.labels], ['unrelated']);
    assert.equal(f.calls.filter(call => call === 'remove').length, 1);
  }
});

test('intentional unsafe-rename skip removes omission label and verifies visible state', async () => {
  const f = fixture({files: [file('README.md', {status: 'renamed', previous_filename: 'conn.go'})],
    labels: [label, 'unrelated']});
  const original = await guard.snapshot(f.github, repo, 20);
  const {error, logs} = await adapter(f, original.hash, {UNSAFE_RENAME: 'true', LABELER_OUTCOME: 'skipped'});
  assert.ifError(error);
  assert.match(logs[0], /omit=false; actual label checked/);
  assert.deepEqual([...f.labels], ['unrelated']);
  assert.equal(f.calls.filter(call => call === 'remove').length, 1);
});

test('failed or skipped setup, guard and labeler clean up without requiring the helper', async () => {
  for (const key of ['TARGET_OUTCOME', 'CHECKOUT_OUTCOME', 'INSTALL_OUTCOME', 'GUARD_OUTCOME', 'LABELER_OUTCOME']) {
    for (const outcome of ['failure', 'skipped', 'cancelled', '']) {
      const f = fixture({labels: [label, 'unrelated']});
      const {error} = await adapter(f, '', {[key]: outcome}, () => { throw new Error('Must not require helper'); });
      assert.match(error.message, /predecessor failed or unexpectedly skipped/);
      assert.deepEqual([...f.labels], ['unrelated']);
      assert.deepEqual(f.calls, ['remove']);
    }
  }
  const f = fixture({labels: [label]});
  const {error} = await adapter(f, '', {}, () => { throw new Error('Helper missing'); });
  assert.match(error.message, /Helper missing/);
  assert.deepEqual(f.calls, ['remove']);
});

test('cleanup API failures remain visible without losing the original failure or retrying', async () => {
  const f = fixture({cleanupFailure: true});
  const result = await adapter(f, '', {INSTALL_OUTCOME: 'failure'});
  assert.match(result.error.message, /predecessor failed/);
  assert.match(result.logs[0], /cleanup failed: Removal unavailable/);
  assert.deepEqual(f.calls, ['remove']);
  const unsafe = fixture({cleanupFailure: true});
  const result2 = await adapter(unsafe, '', {UNSAFE_RENAME: 'true', LABELER_OUTCOME: 'skipped'});
  assert.match(result2.error.message, /Removal unavailable/);
  assert.deepEqual(unsafe.calls, ['remove']);
});

async function confirm(f, context = {repo, eventName: 'workflow_dispatch'}) {
  const outputs = {};
  const run = new AsyncFunction('github', 'context', 'core', 'process', confirmScript);
  let error;
  try {
    await run(f.github, context, {setOutput: (key, value) => {outputs[key] = value;}},
      {env: {PR_NUMBER: '20'}});
  } catch (caught) {error = caught;}
  return {outputs, error};
}

function finalizerEnvironment(states, mapping = steps.at(-1).env) {
  return Object.fromEntries(Object.entries(mapping).map(([name, value]) => {
    const match = String(value).match(/^\$\{\{ steps\.(\w+)\.(outcome|outputs\.([\w-]+)) \}\}$/);
    const state = match && states[match[1]];
    return [name, match ? (match[3] ? state?.outputs?.[match[3]] : state?.outcome) ?? '' : String(value)];
  }));
}

test('actual workflow mapping preserves target safety, cleanup and successful verification', async () => {
  const issue = fixture({labels: [label, 'unrelated']});
  issue.github.rest.pulls.get = async () => {throw {status: 404};};
  const target = await confirm(issue);
  assert.equal(target.error.status, 404);
  const issueEnvironment = finalizerEnvironment({target: {outcome: 'failure', outputs: target.outputs}});
  const result = await adapter(issue, '', issueEnvironment, () => {throw new Error('Must not load helper');});
  assert.match(result.error.message, /not confirmed as a pull request/);
  assert.deepEqual([...issue.labels], [label, 'unrelated']);
  assert.ok(!issue.calls.includes('remove'));

  const pr = fixture({labels: [label, 'unrelated']});
  const confirmed = await confirm(pr);
  assert.ifError(confirmed.error);
  const prEnvironment = finalizerEnvironment({
    target: {outcome: 'success', outputs: confirmed.outputs}, checkout: {outcome: 'failure'}
  });
  const failedSetup = await adapter(pr, '', prEnvironment, () => {throw new Error('Must not load helper');});
  assert.match(failedSetup.error.message, /predecessor failed/);
  assert.deepEqual([...pr.labels], ['unrelated']);
  assert.deepEqual(pr.calls, ['get', 'remove']);

  const success = fixture({labels: [label, 'unrelated']});
  const successTarget = await confirm(success);
  assert.ifError(successTarget.error);
  const snapshot = await guard.snapshot(success.github, repo, 20);
  const successEnvironment = finalizerEnvironment({
    target: {outcome: 'success', outputs: successTarget.outputs},
    checkout: {outcome: 'success'}, install: {outcome: 'success'},
    guard: {outcome: 'success', outputs: {hash: snapshot.hash, 'unsafe-rename': 'false'}},
    labeler: {outcome: 'success'}
  });
  const verified = await adapter(success, '', successEnvironment);
  assert.ifError(verified.error);
  assert.deepEqual([...success.labels], [label, 'unrelated']);
  assert.ok(!success.calls.includes('remove'));
});

test('target confirmation precedes checkout and accepts manual PR or trusted PR event identity', async () => {
  assert.ok(steps.findIndex(step => step.id === 'target') < steps.findIndex(step => step.id === 'checkout'));
  const manual = fixture();
  const first = await confirm(manual);
  assert.ifError(first.error);
  assert.deepEqual(first.outputs, {'confirmed-pr': 'true'});
  assert.deepEqual(manual.calls, ['get']);
  const event = fixture({failGetAt: 1});
  const second = await confirm(event, {repo, eventName: 'pull_request_target',
    payload: {pull_request: {number: 20}}});
  assert.ifError(second.error);
  assert.deepEqual(second.outputs, {'confirmed-pr': 'true'});
  assert.deepEqual(event.calls, []);
});

test('ordinary issue, unavailable lookup and mismatched identity never enable label mutation', async () => {
  for (const options of [{failGetAt: 1}, {revisions: [{number: 21}]}]) {
    const f = fixture({...options, labels: [label, 'unrelated']});
    const target = await confirm(f);
    assert.ok(target.error);
    assert.deepEqual(target.outputs, {});
    const result = await adapter(f, '', {CONFIRMED_PR: '', TARGET_OUTCOME: 'failure'},
      () => {throw new Error('Must not load helper for unconfirmed target');});
    assert.match(result.error.message, /not confirmed as a pull request/);
    assert.deepEqual([...f.labels], [label, 'unrelated']);
    assert.ok(!f.calls.includes('remove'));
  }
  const issue = fixture({labels: [label, 'unrelated']});
  issue.github.rest.pulls.get = async () => {throw {status: 404};};
  const target = await confirm(issue);
  assert.equal(target.error.status, 404);
  const result = await adapter(issue, '', {CONFIRMED_PR: '', TARGET_OUTCOME: 'failure'});
  assert.match(result.error.message, /labels were not changed/);
  assert.deepEqual([...issue.labels], [label, 'unrelated']);
  assert.ok(!issue.calls.includes('remove'));
});

test('confirmed manual PR retains helper-independent cleanup after later failures', async () => {
  for (const key of ['CHECKOUT_OUTCOME', 'INSTALL_OUTCOME', 'GUARD_OUTCOME', 'LABELER_OUTCOME']) {
    const f = fixture({labels: [label, 'unrelated']});
    const target = await confirm(f);
    assert.ifError(target.error);
    const result = await adapter(f, '', {CONFIRMED_PR: target.outputs['confirmed-pr'], [key]: 'failure'},
      () => {throw new Error('Must not need helper for predecessor failure');});
    assert.match(result.error.message, /predecessor failed/);
    assert.deepEqual([...f.labels], ['unrelated']);
    assert.deepEqual(f.calls, ['get', 'remove']);
  }
});

test('trusted PR event confirmation survives later lookup and setup failures', async () => {
  const f = fixture({labels: [label, 'unrelated'], failGetAt: 1});
  const target = await confirm(f, {repo, eventName: 'pull_request_target',
    payload: {pull_request: {number: 20}}});
  assert.ifError(target.error);
  await assert.rejects(guard.snapshot(f.github, repo, 20), /lookup unavailable/);
  const result = await adapter(f, '', {CONFIRMED_PR: target.outputs['confirmed-pr'],
    GUARD_OUTCOME: 'failure'}, () => {throw new Error('Helper must not be loaded');});
  assert.match(result.error.message, /predecessor failed/);
  assert.deepEqual(f.calls, ['get', 'remove']);
  assert.deepEqual([...f.labels], ['unrelated']);
});

test('workflow adapters use environment input and emit bounded verified snapshot outputs', async () => {
  assert.equal(workflow.on.workflow_dispatch.inputs.pr_number.type, 'number');
  assert.equal(workflow.jobs.classify.env.PR_NUMBER,
    '${{ needs.target.outputs.number }}');
  const run = new AsyncFunction('github', 'context', 'core', 'require', 'process', collectScript);
  const outputs = {};
  const f = fixture();
  await run(f.github, {repo}, {setOutput: (key, value) => { outputs[key] = value; }, info: () => {}},
    workflowRequire, {env: {PR_NUMBER: '20'}});
  assert.deepEqual(Object.keys(outputs), ['hash', 'unsafe-rename']);
  assert.equal(outputs['unsafe-rename'], 'false');
  const invalid = await adapter(f, '', {PR_NUMBER: '01'});
  assert.match(invalid.error.message, /canonical positive safe PR number/);
  assert.equal(steps.at(-1).if, 'always()');
  assert.equal(steps.find(step => step.id === 'checkout').with.ref, '${{ github.event.merge_group.base_sha || github.sha }}');
  assert.equal(steps.find(step => step.id === 'checkout').with['persist-credentials'], false);
  assert.equal(steps.find(step => step.id === 'install').run, 'npm ci --ignore-scripts --prefix .github');
  const action = steps.find(step => step.id === 'labeler');
  assert.equal(action.if, "success() && steps.guard.outputs.unsafe-rename == 'false'");
  assert.equal(action.with['sync-labels'], true);
  assert.equal(action.with['pr-number'], '${{ env.PR_NUMBER }}');
  for (const script of scripts) assert.ok(!script.includes('${{'));
});

test('local Jira caller filters only whole marker add/remove events', () => {
  const jira = yaml.load(readFileSync(join(__dirname, '../workflows/call_jira_sync.yml'), 'utf8'));
  const condition = jira.jobs['jira-sync'].if;
  // GitHub string comparisons are case-insensitive. Normalize event values to
  // exercise that documented expression behavior, including absent labels.
  const evaluate = (action, name) => new Function('github', `return ${condition}`)({
    event: {action, label: {name: name?.toLowerCase() ?? ''}}
  });
  for (const action of ['labeled', 'unlabeled']) {
    for (const name of [label, 'OMIT-FROM-RELEASE-NOTES', 'Omit-from-release-notes']) {
      assert.equal(evaluate(action, name), false, `${action}: ${name}`);
    }
    for (const name of ['prefix-omit-from-release-notes', 'omit-from-release-notes-extra',
      'bug', '', undefined]) assert.equal(evaluate(action, name), true);
  }
  for (const action of ['opened', 'edited', 'ready_for_review', 'review_requested', 'closed']) {
    assert.equal(evaluate(action, label), true, action);
  }
  assert.deepEqual(jira.on.pull_request_target.types,
    ['opened', 'edited', 'ready_for_review', 'review_requested', 'labeled', 'unlabeled', 'closed']);
  assert.equal(jira.jobs['jira-sync'].uses,
    'scylladb/github-automation/.github/workflows/main_pr_events_jira_sync.yml@main');
});

test('merged-PR backfills load event tooling rather than the old PR base or head', () => {
  const expression = steps.find(step => step.id === 'checkout').with.ref.replace(/^\$\{\{\s*|\s*\}\}$/g, '');
  const checkoutRef = new Function('github', `return ${expression}`);
  for (const event of [{pull_request: {head: {sha: 'untrusted'}, base: {sha: 'old-base'}}}, {}]) {
    assert.equal(checkoutRef({sha: 'trusted-default-event', event: {merge_group: {}, ...event}}), 'trusted-default-event');
  }
});

test('dispatch precondition rejects non-default refs before checkout and unconfirmed cleanup', async () => {
  assert.equal(steps[0].name, 'Require default-branch manual dispatch');
  const run = new AsyncFunction('context', steps[0].with.script);
  const payload = {repository: {default_branch: 'master'}};
  await run({eventName: 'workflow_dispatch', ref: 'refs/heads/master', payload});
  await run({eventName: 'pull_request_target', ref: 'refs/heads/release-branch', payload});
  for (const ref of ['refs/heads/feature', 'refs/tags/v1.2.3']) {
    await assert.rejects(run({eventName: 'workflow_dispatch', ref, payload}), /repository default branch/);
  }
  const f = fixture({labels: [label, 'unrelated']});
  const {error} = await adapter(f, '', {CONFIRMED_PR: '', TARGET_OUTCOME: 'skipped',
    CHECKOUT_OUTCOME: 'skipped', INSTALL_OUTCOME: 'skipped', GUARD_OUTCOME: 'skipped',
    LABELER_OUTCOME: 'skipped'}, () => {throw new Error('Must not load helper');});
  assert.match(error.message, /not confirmed as a pull request/);
  assert.deepEqual([...f.labels], [label, 'unrelated']);
  assert.deepEqual(f.calls, []);
});


test('queue caller selects one PR and grants the classifier required permissions', async () => {
  assert.deepEqual(workflow.on.workflow_call, null);
  assert.equal(workflow.jobs.classify.needs, 'target');
  assert.equal(workflow.jobs.classify.concurrency.group, 'release-notes-${{ needs.target.outputs.number }}');
  const run = new AsyncFunction('context', 'core', workflow.jobs.target.steps[0].with.script);
  const select = async context => {
    const outputs = {};
    await run(context, {setOutput: (key, value) => {outputs[key] = value;}});
    return outputs.number;
  };
  const queue = head_ref => ({eventName: 'merge_group', payload: {action: 'checks_requested',
    merge_group: {head_ref, base_ref: 'refs/heads/master'}}});
  for (const ref of ['refs/heads/gh-readonly-queue/master/pr-20', 'refs/heads/gh-readonly-queue/master/pr-20-abc123']) {
    assert.equal(await select(queue(ref)), '20');
  }
  for (const ref of ['refs/heads/master', 'refs/heads/gh-readonly-queue/master/pr-0',
    'refs/heads/gh-readonly-queue/master/pr-20/pr-21', 'refs/heads/gh-readonly-queue/other/pr-20']) {
    await assert.rejects(select(queue(ref)), /single native queue entry/);
  }
  const wrongBase = queue('refs/heads/gh-readonly-queue/master/pr-20');
  wrongBase.payload.merge_group.base_ref = 'refs/heads/other';
  await assert.rejects(select(wrongBase), /single native queue entry/);
  assert.equal(await select({eventName: 'pull_request_target', payload: {pull_request: {number: 20}}}), '20');
  assert.equal(await select({eventName: 'workflow_dispatch', payload: {inputs: {pr_number: '20'}}}), '20');
  await assert.rejects(select({eventName: 'workflow_dispatch', payload: {inputs: {pr_number: '01'}}}), /canonical positive safe/);
  const caller = yaml.load(readFileSync(join(__dirname, '../workflows/release-queue.yml'), 'utf8'));
  assert.equal(caller.jobs['release-notes'].permissions.issues, 'write');
  assert.equal(caller.jobs['release-notes'].permissions['pull-requests'], 'write');
  const expression = steps.find(step => step.id === 'checkout').with.ref.replace(/^\$\{\{\s*|\s*\}\}$/g, '');
  const checkoutRef = new Function('github', `return ${expression}`);
  assert.equal(checkoutRef({sha: 'untrusted-queue-commit', event: {merge_group: {base_sha: 'trusted-master'}}}), 'trusted-master');
  const f = fixture();
  const confirmed = await confirm(f, {...queue('refs/heads/gh-readonly-queue/master/pr-20'), repo});
  assert.ifError(confirmed.error);
  assert.deepEqual(confirmed.outputs, {'confirmed-pr': 'true'});
  assert.deepEqual(f.calls, ['get']);
});
