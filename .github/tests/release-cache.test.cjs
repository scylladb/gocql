// Copyright (C) 2026 ScyllaDB SPDX-License-Identifier: Apache-2.0
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const {spawnSync} = require('node:child_process');
const {test} = require('node:test');
const yaml = require('js-yaml');

const load = name => yaml.load(readFileSync(join(__dirname, '../workflows', name), 'utf8'));
const workflow = load('build.yml');
const pinnedAction = (step, name) => assert.match(step.uses, new RegExp(`^actions/${name}@[0-9a-f]{40}$`));

function mandatory(job, checkSteps = true) {
  // Default success() scheduling propagates failed/skipped dependencies.
  assert.equal(job.if, undefined, 'job must not bypass or conditionally skip its gate');
  assert.equal(job['continue-on-error'], undefined, 'job failure must remain blocking');
  for (const step of checkSteps ? job.steps ?? [] : []) {
    assert.equal(step.if, undefined, 'required step must not be conditional');
    assert.equal(step['continue-on-error'], undefined, 'required step failure must propagate');
  }
}

function trustedAutomation(current) {
  const job = current.jobs.automation;
  mandatory(job);
  assert.equal(job.uses, undefined);
  assert.equal(job.needs, undefined);
  assert.equal(job.strategy, undefined);
  assert.equal(job.env, undefined);
  assert.equal(job.defaults, undefined);
  assert.equal(job.container, undefined);
  assert.equal(job.services, undefined);
  assert.doesNotMatch(JSON.stringify(job), /inputs\.|needs\.|matrix\./,
    'automation must not consume candidate inputs, outputs or dependency metadata');
  const [source, runtime, tests] = job.steps;
  assert.equal(job.steps.length, 3, 'no candidate artifact, cache or extra execution steps');
  pinnedAction(source, 'checkout');
  assert.deepEqual(source.with, {'persist-credentials': false, ref: '${{ github.sha }}'});
  pinnedAction(runtime, 'setup-node');
  assert.deepEqual(runtime.with, {'node-version': '24'});
  assert.equal(tests.run.trim(),
    'npm ci --ignore-scripts --prefix .github\nnode --test .github/tests/*.test.cjs');
  for (const step of job.steps) {
    assert.deepEqual(Object.keys(step).filter(key => key !== 'name').sort(),
      step === tests ? ['run'] : ['uses', 'with']);
  }
}

function requiredAutomation(current) {
  mandatory(current.jobs.automation);
  mandatory(current.jobs.build, false);
  assert.deepEqual(current.jobs.build.needs, ['matrix', 'automation']);
}

test('shared Build tests caller workflow tooling without candidate checkout or added caches', () => {
  trustedAutomation(workflow);
  assert.deepEqual(workflow.permissions, {contents: 'read'});
});

test('checkout boundary rejects candidate refs, artifacts, cache and dependency script execution', () => {
  for (const mutate of [
    job => { job.steps[0].with.ref = '${{ inputs.target_commit }}'; },
    job => { job.steps[0].with['persist-credentials'] = true; },
    job => { job.steps[0].with.repository = '${{ inputs.repository }}'; },
    job => { job.env = {CANDIDATE: '${{ inputs.target_commit }}'}; },
    job => { job.defaults = {run: {'working-directory': 'candidate'}}; },
    job => { job.steps.splice(2, 0, {uses: 'actions/download-artifact@candidate'}); },
    job => { job.steps.splice(2, 0, {uses: 'actions/cache@candidate'}); },
    job => { job.steps[1].with.cache = 'npm'; },
    job => { job.steps[2].run = job.steps[2].run.replace(' --ignore-scripts', ''); },
    job => { job.steps[2].run = 'node candidate/helper.cjs'; }
  ]) {
    const current = structuredClone(workflow);
    mutate(current.jobs.automation);
    assert.throws(() => trustedAutomation(current), assert.AssertionError);
  }
});

test('automation failure blocks the Go matrix in every shared Build context', () => {
  requiredAutomation(workflow);
  for (const mutate of [
    current => { current.jobs.build.needs = ['matrix']; },
    current => { current.jobs.build.if = 'always()'; },
    current => { current.jobs.automation.if = "github.event_name != 'workflow_dispatch'"; },
    current => { current.jobs.automation['continue-on-error'] = true; },
    current => { current.jobs.automation.steps[2]['continue-on-error'] = true; },
    current => { current.jobs.automation.steps[2].if = 'false'; }
  ]) {
    const current = structuredClone(workflow);
    mutate(current);
    assert.throws(() => requiredAutomation(current), assert.AssertionError);
  }
});

test('action pin updates retain the automation checkout boundary', () => {
  const current = structuredClone(workflow);
  for (const step of current.jobs.automation.steps.filter(step => step.uses)) {
    step.uses = step.uses.replace(/@[0-9a-f]{40}$/, '@' + 'a'.repeat(40));
  }
  trustedAutomation(current);
  for (const name of ['checkout', 'setup-node']) {
    assert.throws(() => pinnedAction({uses: `actions/${name}@main`}, name));
  }
});

test('candidate build keeps its source separate from automation tooling', () => {
  const source = workflow.jobs.build.steps.find(step => step.uses?.startsWith('actions/checkout@'));
  pinnedAction(source, 'checkout');
  assert.equal(source.with.ref, '${{ inputs.target_commit }}');
  assert.equal(source.with['persist-credentials'], false);
});

test('all callers retain candidate and architecture inputs, with blocking downstream gates', () => {
  for (const name of ['pr.yml', 'release-queue.yml', 'release-checks.yml', 'release.yml']) {
    const caller = load(name);
    const build = caller.jobs.build;
    assert.equal(build['continue-on-error'], undefined);
    assert.equal(build.uses, './.github/workflows/build.yml');
    const target = {'pr.yml': '${{ github.sha }}',
      'release-queue.yml': '${{ needs.candidate.outputs.target }}',
      'release-checks.yml': '${{ inputs.target }}',
      'release.yml': '${{ needs.preflight.outputs.resolved_sha }}'}[name];
    assert.equal(build.with.target_commit, target);
    assert.equal(build.with.arch, name === 'pr.yml'
      ? "${{ contains(github.event.pull_request.labels.*.name, 'run-pre-release-tests') && 'amd64,arm64' || 'amd64' }}"
      : 'amd64,arm64');
    if (caller.jobs.integration) {
      assert.equal(caller.jobs.integration.with.target_commit, target);
    }
    const gate = caller.jobs.gate ?? caller.jobs['publication-gate'];
    if (gate) {
      assert.ok(gate.needs.includes('build'));
      assert.ok(gate.if === undefined || gate.if === 'always()');
      if (gate.if === undefined) continue;
      const step = gate.steps[0];
      const buildVariable = Object.keys(step.env).find(key => step.env[key] === '${{ needs.build.result }}');
      assert.ok(buildVariable);
      // Execute the actual gate shell: a skipped Build after automation failure
      // must fail the required caller gate even if integration reports success.
      for (const result of ['success', 'failure', 'skipped', 'cancelled']) {
        const run = spawnSync('bash', ['-e', '-c', step.run], {
          env: {...process.env, ...Object.fromEntries(Object.keys(step.env).map(key => [key, 'success'])),
            RELEASE: 'false', [buildVariable]: result}
        });
        assert.ifError(run.error);
        assert.equal(run.status === 0, result === 'success', `${name}: ${result}`);
      }
    }
    if (name === 'release.yml') {
      assert.equal(build.needs, 'preflight');
      assert.ok(caller.jobs['publication-gate'].needs.includes('build'));
    }
  }
  const lint = load('lint.yml').jobs.lint;
  mandatory(lint);
  assert.equal(lint.steps[0].with.ref, '${{ inputs.target_commit }}');
  assert.equal(lint.steps.at(-1).run, 'make check');
});
