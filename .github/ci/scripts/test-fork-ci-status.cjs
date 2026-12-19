// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Adapted from apache/arrow-rs .github/ci/scripts/test-fork-ci-status.cjs.
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const { readFileSync } = fs;
const os = require('node:os');
const path = require('node:path');
const { test } = require('node:test');

function workflow(name) {
  return JSON.parse(execFileSync('python3', [
    '-c', 'import json, sys, yaml; print(json.dumps(yaml.safe_load(sys.stdin)))',
  ], {
    input: readFileSync(path.join(__dirname, '../../workflows', name)),
    encoding: 'utf8',
  }));
}
const bridgeWorkflow = workflow('fork_ci_status.yml');
// The Java CI workflow the bridge mirrors, with the id of its aggregate job.
const ci = {
  file: 'bot.yml', name: 'Java CI', aggregate: 'java-ci-result',
  workflow: workflow('bot.yml'),
};
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
const bridge = new AsyncFunction('github', 'context', 'core', 'Date',
  bridgeWorkflow.jobs.bridge.steps[0].with.script);
const now = Date.UTC(2026, 9, 20, 12);
class Clock extends Date { static now() { return now; } }
const sha = 'a'.repeat(40);
const pr = {
  number: 10, state: 'open', updated_at: new Date(now).toISOString(),
  head: {
    sha, ref: 'feature',
    repo: { owner: { login: 'contributor' }, name: 'hudi', full_name: 'contributor/hudi' },
  },
  base: { ref: 'master' },
};
const run = (id = 1, extra = {}) => ({
  id, event: 'push', head_sha: sha, head_branch: 'feature', run_attempt: 1,
  status: 'completed', conclusion: 'success',
  html_url: 'https://github.com/contributor/hudi/actions/runs/' + id,
  ...extra,
});

// runs and workflowState describe the fork's bot.yml.
async function execute({
  event = 'schedule', checks = [], runs = [run()], workflowState = 'active',
  recent = [pr], slice = [pr], candidates = [pr], repo = 'hudi',
  owner = 'apache', runError, count = 1, notification = {}, checkErrors = {},
  files = [{ filename: 'hudi-common/src/main/java/A.java' }],
} = {}) {
  const writes = [], calls = [], failures = [];
  let sweepPage;
  const github = { rest: { checks: {}, actions: {}, pulls: {} } };
  github.rest.checks.listForRef = async () => {};
  github.rest.pulls.listFiles = async () => {};
  github.rest.pulls.list = async (params) => {
    calls.push(['pulls', params]);
    if (params.per_page === 1) return {
      data: count ? [pr] : [],
      headers: count ? { link: '<https://api.github.com/pulls?per_page=1&page=' + count + '>; rel="last"' } : {},
    };
    assert.equal(params.per_page, 25);
    sweepPage = params.page;
    return { data: slice };
  };
  github.rest.actions.listWorkflowRuns = async (params) => {
    calls.push(['runs', params]);
    assert.equal(params.owner, 'contributor');
    assert.equal(params.head_sha, sha);
    assert.equal(params.branch, 'feature');
    assert.equal(params.workflow_id, 'bot.yml');
    if (runError) throw Object.assign(new Error('API failure'), { status: runError });
    return { data: { workflow_runs: runs } };
  };
  github.rest.actions.getWorkflow = async (params) => {
    assert.equal(params.workflow_id, 'bot.yml');
    if (workflowState === null) throw Object.assign(new Error('Not Found'), { status: 404 });
    return { data: { state: workflowState } };
  };
  github.rest.checks.create = async (payload) => writes.push({ method: 'create', ...payload });
  github.rest.checks.update = async (payload) => writes.push({ method: 'update', ...payload });
  github.paginate = async (fn, params) => {
    if (fn === github.rest.checks.listForRef) {
      calls.push(['checks', params]);
      if (checkErrors[params.ref]) throw new Error(checkErrors[params.ref]);
      return checks;
    }
    if (fn === github.rest.pulls.listFiles) {
      calls.push(['files', params]);
      assert.deepEqual(params, { owner, repo, pull_number: 10, per_page: 100 });
      return files;
    }
    assert.equal(fn, github.rest.pulls.list);
    assert.equal(params.head, 'contributor:feature');
    return candidates;
  };
  github.paginate.iterator = async function* () {
    for (let i = 0; i < recent.length; i += 100) yield { data: recent.slice(i, i + 100) };
  };
  await bridge(github, {
    repo: { owner, repo }, eventName: event,
    payload: { workflow_run: {
      event: 'pull_request', head_sha: sha, head_branch: 'feature',
      head_repository: pr.head.repo, pull_requests: [], ...notification,
    } },
  }, { info: () => {}, setFailed: (message) => failures.push(message) }, Clock);
  return { writes, calls, sweepPage, failures };
}
async function existing(runValue = run()) {
  const { writes } = await execute({ runs: [runValue] });
  return {
    id: 100, app: { slug: 'github-actions' }, external_id: 'hudi-fork-ci:10',
    ...writes[0], conclusion: writes[0].conclusion || null,
  };
}

test('CI completion discovers a fork PR even when the event PR list is empty', async () => {
  const { writes } = await execute({ event: 'workflow_run' });
  assert.equal(writes.length, 1);
  assert.equal(writes[0].head_sha, sha);
  assert.equal(writes[0].name, 'CI (fork)');
  assert.equal(writes[0].conclusion, 'success');
  assert.equal(writes[0].details_url, run().html_url);
});
test('notifications ignore stale branch heads, release PRs, closed PRs and deleted forks', async () => {
  for (const candidate of [
    { ...pr, head: { ...pr.head, sha: 'b'.repeat(40) } },
    { ...pr, base: { ref: 'release-1.2' } },
    { ...pr, state: 'closed' },
    { ...pr, head: { ...pr.head, repo: null } },
  ]) {
    assert.deepEqual((await execute({ event: 'workflow_run', candidates: [candidate] })).writes, []);
  }
});
test('upstream pushes and merge-queue completions cannot create fork checks', async () => {
  for (const event of ['push', 'merge_group']) {
    assert.deepEqual((await execute({ event: 'workflow_run', notification: { event } })).writes, []);
  }
});
test('the bridge does nothing when copied into a fork', async () => {
  const result = await execute({ owner: 'contributor' });
  assert.deepEqual(result.calls, []);
  assert.deepEqual(result.writes, []);
});
test('only runs for the exact branch head on push/manual events are mirrored', async () => {
  const result = await execute({ runs: [
    run(8, { head_sha: 'b'.repeat(40) }),
    run(7, { head_branch: 'other' }),
    run(6, { event: 'pull_request' }),
    run(5, { event: 'workflow_dispatch' }),
    run(1),
  ] });
  assert.equal(result.writes[0].details_url, run(5).html_url);
});
// A fork with Actions turned off in its settings still lists bot.yml as active, so an active
// workflow without a run asks for action as loudly as a disabled one.
for (const [state, expected, title] of [
  ['active', 'action_required', 'No fork CI run for this commit'],
  ['disabled_manually', 'action_required', 'Enable CI on your fork'],
  ['disabled_fork', 'action_required', 'Enable CI on your fork'],
  [null, 'action_required', 'Enable CI on your fork'],
]) {
  test('missing run reports workflow state ' + state, async () => {
    const { writes, calls } = await execute({ runs: [], workflowState: state });
    assert.equal(writes[0].conclusion, expected);
    assert.equal(writes[0].output.title, title);
    assert.equal(writes[0].details_url, 'https://github.com/contributor/hudi/actions');
    assert.match(writes[0].output.summary, /^No Java CI run was found for /);
    assert.match(writes[0].output.summary, /Enable Actions on your fork/);
    assert.match(writes[0].output.summary, /only docs or images is skipped by the path filter/);
    assert.deepEqual(JSON.parse(writes[0].output.text).runs.map((item) => item.run_id), [null]);
    // Only an active workflow needs the PR's files to tell a docs-only change apart.
    assert.equal(calls.some(([kind]) => kind === 'files'), state === 'active');
  });
}
// [case, PR files, whether the missing run is expected]
for (const [name, files, docsOnly] of [
  ['docs and images', [{ filename: 'README.md' }, { filename: 'rfc/rfc-1/a.png' }, { filename: '.gitignore' }], true],
  ['a doc renamed from another doc', [{ filename: 'b.md', previous_filename: 'a.md' }], true],
  ['a nested .gitignore', [{ filename: 'hudi-common/.gitignore' }], false],
  ['a doc renamed from code', [{ filename: 'A.md', previous_filename: 'A.java' }], false],
  ['docs and code', [{ filename: 'README.md' }, { filename: 'pom.xml' }], false],
  ['no files', [], false],
  ['the files API limit', Array.from({ length: 3000 }, (_, index) => ({ filename: index + '.md' })), false],
]) {
  test('a missing run on a PR with ' + name + ' ' + (docsOnly ? 'is expected' : 'asks for action'), async () => {
    const { writes } = await execute({ runs: [], files });
    assert.equal(writes[0].conclusion, docsOnly ? 'neutral' : 'action_required');
    assert.equal(writes[0].output.title,
      docsOnly ? 'No fork CI run: docs-only change' : 'No fork CI run for this commit');
  });
}
test('the docs-only paths of the bridge are what the push filter of bot.yml ignores', () => {
  const script = bridgeWorkflow.jobs.bridge.steps[0].with.script;
  const list = (name) => JSON.parse(new RegExp('const ' + name + ' = (\\[[^\\]]*\\]);').exec(script)[1].replace(/'/g, '"'));
  const ignored = ci.workflow.true.push.paths.filter((pattern) => pattern.startsWith('!')).map((pattern) => pattern.slice(1));
  assert.deepEqual(
    [...list('DOCS_EXTENSIONS').map((extension) => '**' + extension), ...list('DOCS_ROOT_FILES')].sort(),
    [...ignored].sort());
});
test('a missing workflow endpoint is handled as missing CI', async () => {
  const { writes } = await execute({ runError: 404, workflowState: null });
  assert.equal(writes[0].conclusion, 'action_required');
});
test('permission, rate limit and server errors are not reported as missing CI', async () => {
  for (const runError of [403, 429, 500]) {
    const result = await execute({ runError });
    assert.deepEqual(result.writes, []);
    assert.deepEqual(result.failures, ['#10: API failure']);
    await assert.rejects(execute({ event: 'workflow_run', runError }), /API failure/);
  }
});
for (const conclusion of [
  'failure', 'cancelled', 'timed_out', 'action_required', 'neutral', 'skipped', 'startup_failure', 'stale',
]) {
  test('mirrors ' + conclusion + ' without reporting success', async () => {
    const { writes } = await execute({ runs: [run(1, { conclusion })] });
    assert.equal(writes[0].conclusion,
      ['startup_failure', 'stale'].includes(conclusion) ? 'failure' : conclusion);
  });
}
test('a stale run updates an existing check with failure, not the reserved conclusion', async () => {
  const { writes } = await execute({
    checks: [await existing()], runs: [run(1, { conclusion: 'stale' })],
  });
  assert.equal(writes[0].method, 'update');
  assert.equal(writes[0].conclusion, 'failure');
});
for (const source of ['recent', 'slice']) {
  test('the sweep continues after errors in the ' + source + ' PRs and reports every failure', async () => {
    const broken = ['b', 'c'].map((letter, index) => ({
      ...pr, number: 20 + index, head: { ...pr.head, sha: letter.repeat(40) },
    }));
    const result = await execute({
      recent: [], slice: [], [source]: [...broken, pr], count: 3,
      checkErrors: {
        [broken[0].head.sha]: 'First API failure',
        [broken[1].head.sha]: 'Second API failure',
      },
    });
    assert.equal(result.writes.length, 1);
    assert.equal(result.writes[0].external_id, 'hudi-fork-ci:10');
    assert.equal(result.writes[0].conclusion, 'success');
    assert.deepEqual(result.failures, ['#20: First API failure\n#21: Second API failure']);
  });
}
test('a rerun of the same workflow run updates the existing check', async () => {
  const check = await existing(run(1, { conclusion: 'failure' }));
  const { writes } = await execute({ checks: [check], runs: [run(1, { run_attempt: 2 })] });
  assert.equal(writes[0].method, 'update');
  assert.equal(writes[0].check_run_id, 100);
  assert.equal(writes[0].conclusion, 'success');
  assert.deepEqual(JSON.parse(writes[0].output.text).runs.map((item) => item.run_attempt), [2]);
});
test('a manual run can replace a failed push run', async () => {
  const check = await existing(run(1, { conclusion: 'failure' }));
  const { writes } = await execute({
    checks: [check], runs: [run(2, { event: 'workflow_dispatch' }), run(1)],
  });
  assert.equal(writes[0].details_url, run(2).html_url);
});
test('a deleted run clears its stale success result', async () => {
  const { writes } = await execute({ checks: [await existing()], runs: [] });
  assert.equal(writes[0].method, 'update');
  assert.equal(writes[0].conclusion, 'action_required');
});
test('unchanged results do not consume check write requests', async () => {
  const check = await existing();
  // GitHub can replace details_url with the check's own URL.
  for (const details_url of [check.details_url, 'https://github.com/apache/hudi/runs/100']) {
    assert.deepEqual((await execute({ checks: [{ ...check, details_url }] })).writes, []);
  }
});
test('a same-name check from another app or PR is not overwritten', async () => {
  const check = await existing();
  for (const foreign of [
    { ...check, app: { slug: 'other-app' } },
    { ...check, external_id: 'hudi-fork-ci:20' },
  ]) {
    assert.equal((await execute({ checks: [foreign] })).writes[0].method, 'create');
  }
});
test('recent successful checks wait for the rotating sweep', async () => {
  const { writes, calls } = await execute({ checks: [await existing()], slice: [] });
  assert.deepEqual(writes, []);
  assert.equal(calls.filter(([kind]) => kind === 'runs').length, 0);
});
test('a successful rerun of a failed run is picked up outside the sweep slice', async () => {
  const check = await existing(run(1, { conclusion: 'failure' }));
  assert.equal(check.conclusion, 'failure');
  const { writes } = await execute({ checks: [check], slice: [], runs: [run(1, { run_attempt: 2 })] });
  assert.equal(writes[0].conclusion, 'success');
});
test('late runs are recovered outside the sweep slice', async () => {
  const missing = await execute({ runs: [] });
  const check = { ...await existing(), ...missing.writes[0] };
  const { writes } = await execute({ checks: [check], slice: [] });
  assert.equal(writes[0].conclusion, 'success');
});
for (const status of ['queued', 'in_progress']) {
  test('polls recent ' + status + ' runs outside the sweep slice', async () => {
    const check = await existing(run(1, { status, conclusion: null }));
    const { writes } = await execute({ checks: [check], slice: [] });
    assert.equal(writes[0].conclusion, 'success');
  });
}
test('the sweep reaches old PRs beyond 500 open PRs', async () => {
  const old = { ...pr, updated_at: new Date(now - 24 * 3600 * 1000).toISOString() };
  const { writes, sweepPage } = await execute({ count: 600, recent: [old], slice: [old] });
  assert.equal(sweepPage, Math.floor(now / (15 * 60 * 1000)) % 24 + 1);
  assert.equal(writes.length, 1);
});
test('an active PR appearing in both lists is polled once', async () => {
  const { calls } = await execute();
  assert.deepEqual(calls.filter(([kind]) => kind === 'runs').map(([, params]) => params.workflow_id),
    ['bot.yml']);
});
test('no open PRs means no fork API calls', async () => {
  const result = await execute({ count: 0 });
  assert.equal(result.calls.length, 1);
  assert.deepEqual(result.writes, []);
});

const runUrl = (id) => 'https://github.com/contributor/hudi/actions/runs/' + id;
test('a successful run reports success, links the run and records it', async () => {
  const { writes } = await execute({ runs: [run(1, { run_attempt: 3 })] });
  assert.equal(writes[0].status, 'completed');
  assert.equal(writes[0].conclusion, 'success');
  assert.equal(writes[0].details_url, runUrl(1));
  assert.ok(writes[0].output.summary.includes('- [Java CI](' + runUrl(1) + '): success'));
  assert.deepEqual(JSON.parse(writes[0].output.text).runs, [
    { workflow: 'bot.yml', run_id: 1, run_attempt: 3 },
  ]);
});
test('the check stays in progress until the run completes', async () => {
  for (const status of ['queued', 'in_progress']) {
    const { writes } = await execute({ runs: [run(1, { status, conclusion: null })] });
    assert.equal(writes[0].status, 'in_progress');
    assert.equal(writes[0].conclusion, undefined);
    assert.match(writes[0].output.summary, new RegExp(': ' + status + '$', 'm'));
  }
});


// Evaluates the bot.yml expressions as JavaScript, which shares their syntax for the operators used
// there. needs.*.result becomes the list of the job results, and needs.<job id> an index, since a
// job id may contain hyphens.
function evaluate(expression, scope) {
  const body = expression.replace(/needs\.\*\.result/g, 'Object.values(needs).map((job) => job.result)')
    .replace(/needs\.([A-Za-z_][\w-]*)/g, "needs['$1']");
  return new Function(...Object.keys(scope), 'return (' + body + ');')(...Object.values(scope));
}
function interpolate(value, scope) {
  const whole = /^\s*\$\{\{((?:(?!\}\})[\s\S])*)\}\}\s*$/.exec(value);
  if (whole) return evaluate(whole[1], scope);
  return value.replace(/\$\{\{((?:(?!\}\})[\s\S])*)\}\}/g, (_, expression) => evaluate(expression, scope));
}
const functions = {
  always: () => true,
  cancelled: () => false,
  startsWith: (text, prefix) => text.startsWith(prefix),
  contains: (list, item) => list.includes(item),
};
const withName = (github) => ({ ...github, workflow: ci.name });
const group = (github) => interpolate(ci.workflow.concurrency.group, { github: withName(github) });
const cancels = (github) => interpolate(ci.workflow.concurrency['cancel-in-progress'], { github: withName(github) });
const jobIf = (job, github) => interpolate(ci.workflow.jobs[job].if, { github: withName(github), ...functions });
// Every job but the aggregate is a build job, which some test job needs, or a test job.
const jobs = Object.keys(ci.workflow.jobs).filter((job) => job !== ci.aggregate);
const buildJobs = jobs.filter((job) => jobs.some((other) => ci.workflow.jobs[other].needs === job));
const testJobs = jobs.filter((job) => !buildJobs.includes(job));
const dependents = (build) => testJobs.filter((job) => ci.workflow.jobs[job].needs === build);
// GitHub expressions resolve absent properties to an empty string.
function context({
  event_name, repository = 'apache/hudi', ref = 'refs/heads/feature', sha = 'first',
  number = '', head = '', base_ref = '',
}) {
  return {
    event_name, repository, ref, sha, base_ref,
    event: { pull_request: { number, head: { repo: { full_name: head } } } },
  };
}
const forkPr = context({
  event_name: 'pull_request', ref: 'refs/pull/1/merge', number: 1, head: 'contributor/hudi', base_ref: 'master',
});
const upstreamPr = { ...forkPr, event: { pull_request: { number: 1, head: { repo: { full_name: 'apache/hudi' } } } } };
const queue = context({ event_name: 'merge_group', ref: 'refs/heads/gh-readonly-queue/master/pr-1-first' });
const forkPush = context({ event_name: 'push', repository: 'contributor/hudi' });
const upstreamPush = (branch) => context({ event_name: 'push', ref: 'refs/heads/' + branch });

const FORK_PR = "github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name != github.repository && github.base_ref == 'master'";
const UPSTREAM_PUSH = "github.event_name == 'push' && github.repository == 'apache/hudi' && !startsWith(github.ref, 'refs/heads/release-') && github.ref != 'refs/heads/branch-0.x'";
const FORK_SCHEDULE = "github.event_name == 'schedule' && github.repository != 'apache/hudi'";
// PyYAML resolves the `*route` aliases, so every test job shows the expanded condition.
test('every build and test job carries the route condition, and the aggregate job does not', () => {
  assert.ok(testJobs.length > 1);
  assert.ok(buildJobs.length > 0);
  for (const job of jobs) {
    assert.equal(ci.workflow.jobs[job].if,
      '${{ !(' + FORK_PR + ') && !(' + UPSTREAM_PUSH + ') && !(' + FORK_SCHEDULE + ') }}', job);
  }
  // A test job needs at most one build job, which needs nothing. A test job with the route
  // condition and no status function runs only after its build job succeeded.
  for (const job of buildJobs) assert.equal(ci.workflow.jobs[job].needs, undefined, job);
  for (const job of testJobs) {
    const needs = ci.workflow.jobs[job].needs;
    assert.ok(needs === undefined || buildJobs.includes(needs), job);
  }
  const aggregate = ci.workflow.jobs[ci.aggregate];
  assert.equal(aggregate.if, '${{ always() && !(' + UPSTREAM_PUSH + ') && !(' + FORK_SCHEDULE + ') }}');
  assert.equal(aggregate.env.FORK_PR, '${{ ' + FORK_PR + ' }}');
  // A job missing from needs would never fail the aggregate.
  assert.deepEqual([...aggregate.needs].sort(), [...jobs].sort());
});
// The ASF Actions policy caps the jobs running at once in a workflow at 20, across all matrices.
test('the matrix-expanded jobs stay within the ASF cap of 20 jobs at once', () => {
  const instancesAtOnce = (job) => {
    const strategy = ci.workflow.jobs[job].strategy;
    const matrix = strategy?.matrix;
    const axes = Object.keys(matrix || {}).filter((key) => !['include', 'exclude'].includes(key));
    let instances;
    if (axes.length) {
      // Combining axes with include or exclude needs GitHub's matching rules; extend this count first.
      assert.ok(!('include' in matrix) && !('exclude' in matrix), job);
      instances = axes.reduce((product, axis) => product * matrix[axis].length, 1);
    } else {
      instances = matrix?.include ? matrix.include.length : 1;
    }
    return Math.min(instances, strategy?.['max-parallel'] ?? instances);
  };
  // The jobs that need no other start together. A build job never runs at the same time as the
  // test jobs that need it, so it adds only what it runs beyond them.
  let total = 0;
  for (const job of testJobs.filter((item) => ci.workflow.jobs[item].needs === undefined)) {
    total += instancesAtOnce(job);
  }
  for (const build of buildJobs) {
    const after = dependents(build).reduce((sum, job) => sum + instancesAtOnce(job), 0);
    total += Math.max(instancesAtOnce(build), after);
  }
  assert.ok(total <= 20, 'job instances at once: ' + total);
  // The aggregate job's comment states the current number.
  const stated = /test jobs can currently run (\d+) at once/.exec(
    readFileSync(path.join(__dirname, '../../workflows/bot.yml'), 'utf8'));
  assert.equal(Number(stated?.[1]), total);
});

// test-common-and-other-modules builds and tests the default reactor minus its bundles. A bundle
// missing from BUNDLE_MODULES stays in the reactor and fails to resolve the modules the trimmed
// build no longer installs.
test('BUNDLE_MODULES lists every bundle of the default reactor', () => {
  const pom = readFileSync(path.join(__dirname, '../../../pom.xml'), 'utf8');
  // The first <modules> block is the default reactor; profiles declare theirs later in the file.
  const modules = [.../<modules>([\s\S]*?)<\/modules>/.exec(pom)[1].matchAll(/<module>([^<]+)<\/module>/g)]
    .map((match) => match[1]);
  const bundles = modules.filter((module) => module.startsWith('packaging/'));
  assert.ok(bundles.length > 0);
  const listed = ci.workflow.jobs['test-common-and-other-modules'].env.BUNDLE_MODULES.split(',')
    .map((module) => module.replace(/^!/, ''));
  assert.deepEqual([...listed].sort(), [...bundles].sort());
});

test('IT_MODULES lists every module with integration-test classes but hudi-flink', () => {
  const root = path.join(__dirname, '../../..');
  // The integration-tests profile of the root pom runs **/IT*.java; hudi-flink's ITs run in the
  // flink jobs.
  const modules = new Set();
  const walk = (dir) => {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      if (entry.name.startsWith('.') || entry.name === 'target' || entry.name === 'node_modules') {
        continue;
      }
      const file = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        walk(file);
      } else if (/^IT.*\.java$/.test(entry.name)) {
        const relative = path.relative(root, file).split(path.sep).join('/');
        const module = /^(.+?)\/src\/test\//.exec(relative);
        if (module) {
          modules.add(module[1]);
        }
      }
    }
  };
  walk(root);
  assert.ok(modules.delete('hudi-flink-datasource/hudi-flink'));
  const listed = ci.workflow.jobs['integration-tests'].env.IT_MODULES.split(',');
  assert.deepEqual([...listed].sort(), [...modules].sort());
});

// [case, context, whether the test jobs run, whether the aggregate job runs]
for (const [name, github, tests, aggregate] of [
  ['fork PR to master', forkPr, false, true],
  ['fork PR to release-1.2', { ...forkPr, base_ref: 'release-1.2' }, true, true],
  ['fork PR to branch-0.x', { ...forkPr, base_ref: 'branch-0.x' }, true, true],
  ['same-repository PR to master', upstreamPr, true, true],
  ['merge queue', queue, true, true],
  // Only the event_name guard keeps a queue run from matching FORK_PR if base_ref were set.
  ['merge queue with a base_ref', { ...queue, base_ref: 'master' }, true, true],
  // The merge queue tested the commit; the nightly schedule run tests master in full.
  ['upstream push to master', upstreamPush('master'), false, false],
  ['nightly schedule upstream', context({ event_name: 'schedule', ref: 'refs/heads/master' }), true, true],
  ['nightly schedule on a fork', context({ event_name: 'schedule', repository: 'contributor/hudi', ref: 'refs/heads/master' }), false, false],
  ['upstream push to release-1.2', upstreamPush('release-1.2'), true, true],
  ['upstream push to branch-0.x', upstreamPush('branch-0.x'), true, true],
  ['upstream push to another branch', upstreamPush('feature'), false, false],
  ['fork push to any branch', forkPush, true, true],
  ['manual run on an upstream branch', context({ event_name: 'workflow_dispatch' }), true, true],
]) {
  test('routes ' + name, () => {
    for (const job of jobs) assert.equal(jobIf(job, github), tests, job);
    assert.equal(jobIf(ci.aggregate, github), aggregate, ci.aggregate);
  });
}
function aggregateFails(github, results, overrides = {}) {
  const job = ci.workflow.jobs[ci.aggregate];
  const env = { FORK_PR: String(interpolate(job.env.FORK_PR, { github })) };
  const step = job.steps.find((item) => item.name === 'Fail unless every job succeeded');
  const needs = Object.fromEntries(results.map((result, index) => ['job-' + index, { result }]));
  return interpolate(step.if, { github, env, needs, ...functions, ...overrides });
}
test('the aggregate job accepts skipped test jobs only on fork PRs to master', () => {
  assert.equal(aggregateFails(forkPr, ['skipped', 'skipped', 'skipped']), false);
  for (const results of [['skipped', 'failure'], ['cancelled', 'skipped'], ['success', 'skipped'], ['success', 'success']]) {
    assert.equal(aggregateFails(forkPr, results), true, results.join());
  }
  for (const github of [upstreamPr, forkPush, upstreamPush('release-1.2'), { ...forkPr, base_ref: 'release-1.2' }, queue]) {
    assert.equal(aggregateFails(github, ['success', 'success', 'success']), false);
    for (const results of [['skipped', 'skipped'], ['success', 'skipped'], ['failure', 'success'], ['success', 'cancelled']]) {
      assert.equal(aggregateFails(github, results), true, results.join());
    }
  }
});
// A queue run cancelled before its test jobs started fails on the cancelled jobs.
test('the aggregate job fails a merge queue run cancelled before its test jobs started', () => {
  assert.equal(aggregateFails(queue, ['cancelled', 'cancelled', 'cancelled']), true);
});
// Test selection relies on every queue entry passing its own run. Under HEADGREEN only the head of
// a group must pass, so an entry there would merge the entries ahead of it on a run that skipped
// the jobs they affect.
test('the merge queue requires every entry to pass, which the docs-only skip relies on', () => {
  const asf = JSON.parse(execFileSync('python3', [
    '-c', 'import json, sys, yaml; print(json.dumps(yaml.safe_load(sys.stdin)))',
  ], { input: readFileSync(path.join(__dirname, '../../../.asf.yaml')), encoding: 'utf8' }));
  const queues = asf.github.rulesets.flatMap((ruleset) => ruleset.rules)
    .filter((rule) => rule.type === 'merge_queue');
  assert.equal(queues.length, 1);
  assert.equal(queues[0].parameters.grouping_strategy, 'ALLGREEN',
    'bot.yml skips the tests a queue entry cannot affect, which is safe only under ALLGREEN');
});
test('the aggregate job links the fork run of bot.yml on fork PRs', () => {
  const step = ci.workflow.jobs[ci.aggregate].steps.find((item) => item.name === 'Link to fork CI');
  assert.equal(evaluate(step.if, { env: { FORK_PR: 'true' } }), true);
  assert.equal(evaluate(step.if, { env: { FORK_PR: 'false' } }), false);
  assert.ok(step.run.includes('/actions/workflows/' + ci.file + ')'));
  assert.doesNotMatch(step.run, /\$\{\{/);
});
// Test selection: .github/actions/select-tests and .github/ci/scripts/select_jobs.py.
const root = path.join(__dirname, '../../..');
const actionDir = path.join(root, '.github/actions/select-tests');
// Read on use, so that each test reports a missing action on its own.
const selectAction = () => JSON.parse(execFileSync('python3', [
  '-c', 'import json, sys, yaml; print(json.dumps(yaml.safe_load(sys.stdin)))',
], { input: readFileSync(path.join(actionDir, 'action.yml')), encoding: 'utf8' }));
const selectStep = () => selectAction().runs.steps.find((item) => item.id === 'select');
const selectScript = path.join(root, '.github/ci/scripts/select_jobs.py');
const GATE = "steps.select.outputs.run == 'true'";

test('every build and test job selects right after checkout and gates every later step on it', () => {
  // A hyphenated context property, such as steps.maven-cache, reads as a subtraction in JavaScript.
  const condition = (step) => {
    const whole = /^\s*\$\{\{([\s\S]*)\}\}\s*$/.exec(step.if);
    return (whole ? whole[1] : step.if).replace(/\.([A-Za-z_]\w*(?:-\w+)+)/g, "['$1']");
  };
  const scopes = [];
  for (const sparkProfile of ['spark3.5', 'spark4.2']) {
    for (const flinkProfile of ['flink2.3', 'flink1.20']) {
      for (const event_name of ['push', 'merge_group']) {
        for (const outcome of ['success', 'failure']) {
          for (const cacheHit of ['true', '']) {
            scopes.push({
              matrix: { sparkProfile, flinkProfile }, env: { FLINK_PROFILE: flinkProfile }, github: { event_name },
              steps: { build: { outcome }, 'maven-cache': { outputs: { 'cache-hit': cacheHit } } },
            });
          }
        }
      }
    }
  }
  const fns = { ...functions, endsWith: (text, suffix) => text.endsWith(suffix) };
  for (const job of jobs) {
    const steps = ci.workflow.jobs[job].steps;
    assert.match(steps[0].uses, /^actions\/checkout@/, job);
    // A build job selects for the test jobs that need it, and only for those.
    const select = { name: 'Select tests', id: 'select', uses: './.github/actions/select-tests' };
    if (buildJobs.includes(job)) {
      const { with: inputs, ...rest } = steps[1];
      assert.deepEqual(rest, select, job);
      assert.deepEqual(Object.keys(inputs), ['jobs'], job);
      assert.deepEqual(inputs.jobs.split(' ').sort(), dependents(job).sort(), job);
    } else {
      assert.deepEqual(steps[1], select, job);
    }
    for (const step of steps.slice(2)) {
      const name = job + ': ' + step.name;
      assert.ok(step.if, name);
      assert.ok(step.if.includes(GATE), name);
      // The rest of the condition, as it was before the gate; a step that had none runs on success.
      const rest = step.if.replace(GATE + ' && ', '').replace(' && ' + GATE, '');
      const ungated = { ...step, if: rest === GATE ? 'true' : rest };
      for (const scope of scopes) {
        for (const cancelled of [false, true]) {
          const run = (value) => evaluate(condition(step), {
            ...scope, steps: { ...scope.steps, select: { outputs: { run: value } } }, ...fns, cancelled: () => cancelled,
          });
          assert.equal(run('false'), false, name);
          assert.equal(run(''), false, name);
          assert.equal(run('true'), evaluate(condition(ungated), { ...scope, ...fns, cancelled: () => cancelled }), name);
        }
      }
    }
  }
});
test('the select-tests action reads expressions only through env', () => {
  assert.equal(selectAction().outputs.run.value, '${{ steps.select.outputs.run }}');
  assert.deepEqual(selectStep().env, {
    EVENT_NAME: '${{ github.event_name }}',
    REPOSITORY: '${{ github.repository }}',
    BASE_SHA: '${{ github.event.merge_group.base_sha }}',
    HEAD_SHA: '${{ github.event.merge_group.head_sha }}',
    JOBS: '${{ inputs.jobs }}',
  });
  assert.doesNotMatch(selectStep().run, /\$\{\{/);
});

function selectJobs(paths) {
  const [skipped, reason] = execFileSync('python3', ['-B', selectScript, root], {
    input: paths.map((item) => item + '\n').join(''), encoding: 'utf8',
  }).split('\n');
  return { skipped: skipped.trim().split(/ +/).filter(Boolean), reason };
}
function selectConstants() {
  return JSON.parse(execFileSync('python3', ['-B', '-c', [
    'import json, sys', 'sys.path.insert(0, sys.argv[1])', 'import select_jobs as s',
    'print(json.dumps({"jobs": s.JOB_MODULES, "excluded": s.OTHER_MODULES_EXCLUDED,'
      + ' "profiles": s.OTHER_MODULES_PROFILES, "extensions": s.DOCS_EXTENSIONS, "rootFiles": s.DOCS_ROOT_FILES}))',
  ].join('\n'), path.dirname(selectScript)], { encoding: 'utf8' }));
}
test('select_jobs.py knows the modules of every test job', () => {
  const constants = selectConstants();
  assert.deepEqual(Object.keys(constants.jobs).sort(), [...testJobs].sort());
  for (const [job, modules] of Object.entries(constants.jobs)) {
    for (const module of modules || []) {
      const directories = module.endsWith('/*')
        ? fs.readdirSync(path.join(root, module.slice(0, -2))).map((entry) => path.join(module.slice(0, -2), entry))
        : [module];
      assert.ok(directories.some((directory) => fs.existsSync(path.join(root, directory, 'pom.xml'))), job + ': ' + module);
    }
  }
  // test-common-and-other-modules tests every module but those both its test steps exclude.
  const other = ci.workflow.jobs['test-common-and-other-modules'];
  const exclusions = (name) => other.env[name].split(',').filter((item) => item.startsWith('!')).map((item) => item.slice(1));
  const ft = exclusions('FT_MODULES');
  assert.deepEqual([...constants.excluded].sort(), exclusions('UT_MODULES').filter((item) => ft.includes(item)).sort());
  const [matrix] = other.strategy.matrix.include;
  assert.deepEqual(constants.profiles, [matrix.sparkProfile, matrix.flinkProfile, 'hudi-platform-service']);
  assert.match(other.steps.find((step) => step.name === 'Build Project').run, /-Phudi-platform-service /);
  // Docs and images affect no job, as the push filter ignores them.
  const ignored = ci.workflow.true.push.paths.filter((pattern) => pattern.startsWith('!')).map((pattern) => pattern.slice(1));
  assert.deepEqual([...constants.extensions.map((extension) => '**' + extension), ...constants.rootFiles].sort(),
    [...ignored].sort());
});
// [case, changed paths, the jobs that run, or null for every job, or [] for none]
const spark17 = testJobs.filter((job) => job.startsWith('test-spark-java17-'));
for (const [name, paths, runs] of [
  ['hudi-common', ['hudi-common/src/main/java/A.java'], null],
  ['the root pom', ['pom.xml'], null],
  ['a script outside the modules', ['scripts/ci/test_timing_summary.py'], null],
  ['bot.yml', ['.github/workflows/bot.yml'], null],
  ['an action', ['.github/actions/upload-coverage/action.yml'], null],
  ['select_jobs.py', ['.github/ci/scripts/select_jobs.py'], null],
  ['a nested .gitignore', ['hudi-common/.gitignore'], null],
  ['docs and images', ['README.md', 'rfc/rfc-1/arch.png', 'hudi-common/docs/a.svg', '.gitignore'], []],
  ['another .github file', ['.github/workflows/fork_ci_status.yml', '.github/ci/scripts/test-fork-ci-status.cjs'], []],
  ['hudi-trino, which no job builds', ['hudi-trino/src/main/java/A.java'], []],
  // hudi-spark depends on ${hudi.spark.module}, and test-common-and-other-modules tests the shim.
  ['the Spark 3.5 shim', ['hudi-spark-datasource/hudi-spark3.5.x/src/main/scala/A.scala'],
    testJobs.filter((job) => job !== 'test-flink')],
]) {
  test('select_jobs.py on a change of ' + name, () => {
    const { skipped } = selectJobs(paths);
    assert.deepEqual(skipped.sort(), runs === null ? [] : testJobs.filter((job) => !runs.includes(job)).sort());
  });
}
test('select_jobs.py skips the Spark JDK 17 jobs on a change only in hudi-flink', () => {
  const { skipped, reason } = selectJobs(['hudi-flink-datasource/hudi-flink/src/main/java/A.java']);
  for (const job of spark17) assert.ok(skipped.includes(job), job);
  for (const job of ['test-flink', 'test-common-and-other-modules', 'validate-bundles']) {
    assert.ok(!skipped.includes(job), job);
  }
  assert.equal(reason, 'changed modules: hudi-flink-datasource/hudi-flink');
});
test('select_jobs.py runs the SDP jobs on a change of hudi-integ-test/spark-pipelines', () => {
  const { skipped } = selectJobs(['hudi-integ-test/spark-pipelines/test_harness.py']);
  for (const job of ['validate-bundle-spark4', 'integration-tests']) {
    assert.ok(!skipped.includes(job), job);
  }
  assert.ok(skipped.includes('test-spark-java17-scala-other-2'));
});

// Runs the action's step against local repositories served over file://, as the merge queue and
// fork pushes run it against GitHub.
test('the select-tests action skips only the jobs a change cannot affect, and runs on any error', () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'hudi-select-'));
  const env = { ...process.env, GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: path.join(tmp, 'gitconfig') };
  const git = (cwd, ...args) => execFileSync('git', [
    '-c', 'user.name=ci', '-c', 'user.email=ci@example.com', '-c', 'init.defaultBranch=master', ...args,
  ], { cwd, env, encoding: 'utf8', stdio: 'pipe' }).trim();
  const upstream = path.join(tmp, 'apache', 'hudi.git');
  const fork = path.join(tmp, 'contributor', 'hudi.git');
  const write = (repo, file, content = file) => {
    fs.mkdirSync(path.dirname(path.join(repo, file)), { recursive: true });
    fs.writeFileSync(path.join(repo, file), content + '\n');
  };
  const pom = (artifact, { parent = 'hudi', dependencies = [], modules = [] } = {}) => '<project>'
    + (parent ? '<parent><groupId>org.apache.hudi</groupId><artifactId>' + parent + '</artifactId></parent>' : '')
    + '<artifactId>' + artifact + '</artifactId>'
    + '<modules>' + modules.map((module) => '<module>' + module + '</module>').join('') + '</modules>'
    + '<dependencies>' + dependencies.map((dependency) => '<dependency><groupId>org.apache.hudi</groupId><artifactId>'
      + dependency + '</artifactId></dependency>').join('') + '</dependencies></project>';
  const commit = (repo, message, change) => {
    change();
    git(repo, 'add', '-A');
    git(repo, 'commit', '-qm', message);
    return git(repo, 'rev-parse', 'HEAD');
  };
  const script = selectStep().run;
  const select = ({ event = 'merge_group', repository = 'apache/hudi', base = '', head = '', sha = head, workspace = upstream, job, builds = '' }) => {
    const work = fs.mkdtempSync(path.join(tmp, 'run-'));
    const files = { GITHUB_OUTPUT: path.join(work, 'output'), GITHUB_STEP_SUMMARY: path.join(work, 'summary') };
    const stdout = execFileSync('bash', ['--noprofile', '--norc', '-eo', 'pipefail', '-c', script], {
      cwd: workspace, stdio: 'pipe', env: {
        ...env, ...files, EVENT_NAME: event, REPOSITORY: repository, BASE_SHA: base, HEAD_SHA: head,
        GITHUB_ACTION_PATH: actionDir, GITHUB_SERVER_URL: 'file://' + tmp, GITHUB_REPOSITORY: repository,
        GITHUB_SHA: sha, GITHUB_WORKSPACE: workspace, GITHUB_JOB: job, RUNNER_TEMP: work, JOBS: builds,
      }, encoding: 'utf8',
    });
    const output = readFileSync(files.GITHUB_OUTPUT, 'utf8');
    const summary = readFileSync(files.GITHUB_STEP_SUMMARY, 'utf8');
    assert.match(output, /^run=(true|false)\n$/);
    assert.equal(summary.split('\n').length, 2, summary);
    // The log shows the summary line too.
    assert.ok(stdout.endsWith(summary), stdout);
    return { run: output === 'run=true\n', summary };
  };
  const FLINK = 'test-flink';
  const SPARK = 'test-spark-java17-scala-other-2';
  try {
    fs.mkdirSync(upstream, { recursive: true });
    git(upstream, 'init', '-q');
    git(upstream, 'config', 'uploadpack.allowFilter', 'true');
    git(upstream, 'config', 'uploadpack.allowAnySHA1InWant', 'true');
    const base = commit(upstream, 'base', () => {
      write(upstream, 'pom.xml', pom('hudi', { parent: '', modules: ['hudi-common', 'hudi-flink-datasource', 'hudi-spark-datasource'] }));
      write(upstream, 'hudi-common/pom.xml', pom('hudi-common'));
      write(upstream, 'hudi-flink-datasource/pom.xml', pom('hudi-flink-datasource', { modules: ['hudi-flink'] }));
      write(upstream, 'hudi-flink-datasource/hudi-flink/pom.xml',
        pom('hudi-flink', { parent: 'hudi-flink-datasource', dependencies: ['hudi-common'] }));
      write(upstream, 'hudi-spark-datasource/pom.xml', pom('hudi-spark-datasource', { modules: ['hudi-spark'] }));
      write(upstream, 'hudi-spark-datasource/hudi-spark/pom.xml',
        pom('hudi-spark_${scala.binary.version}', { parent: 'hudi-spark-datasource', dependencies: ['hudi-common'] }));
      for (const file of ['README.md', '.gitignore', 'hudi-common/src/C.java', 'hudi-flink-datasource/hudi-flink/src/F.java',
        '.github/workflows/bot.yml', '.github/workflows/other.yml']) {
        write(upstream, file);
      }
    });
    // [case, change, whether the Flink job runs, whether the Spark job runs, text of the summary]
    for (const [name, change, flink, spark, reason] of [
      ['a hudi-flink change', () => write(upstream, 'hudi-flink-datasource/hudi-flink/src/F.java', 'changed'), true, false,
        'changed modules: hudi-flink-datasource/hudi-flink'],
      ['a hudi-common change', () => write(upstream, 'hudi-common/src/C.java', 'changed'), true, true, 'changed modules: hudi-common'],
      ['docs and images', () => { write(upstream, 'README.md', 'changed'); write(upstream, 'docs/a.png'); }, false, false, 'only docs'],
      ['a .github file the tests do not use', () => write(upstream, '.github/workflows/other.yml', 'changed'), false, false, 'only docs'],
      ['bot.yml', () => write(upstream, '.github/workflows/bot.yml', 'changed'), true, true,
        'changes outside the modules: .github/workflows/bot.yml'],
    ]) {
      git(upstream, 'checkout', '-q', '--detach', base);
      const head = commit(upstream, name, change);
      for (const [job, runs] of [[FLINK, flink], [SPARK, spark]]) {
        const { run, summary } = select({ base, head, job });
        assert.equal(run, runs, name + ': ' + job);
        assert.ok(summary.includes(job + (runs ? ' runs its tests' : ' skips its tests')), summary);
        assert.ok(summary.includes(reason), name + ': ' + summary);
      }
      // A build job builds when any test job it builds for runs.
      for (const [builds, runs] of [[SPARK, spark], [FLINK + ' ' + SPARK, flink || spark]]) {
        const { run, summary } = select({ base, head, job: 'build', builds });
        assert.equal(run, runs, name + ': build for ' + builds);
        assert.ok(summary.includes('build ' + (runs ? 'builds for ' + builds : 'skips its build')), summary);
      }
    }
    // A failed fetch runs the job.
    git(upstream, 'checkout', '-q', '--detach', base);
    const failed = select({ base, head: 'f'.repeat(40), job: SPARK });
    assert.equal(failed.run, true);
    assert.match(failed.summary, /runs its tests \(the selection failed with exit status 128: fatal: /);
    // Other events run every job without looking at the change.
    for (const [event, repository] of [['pull_request', 'apache/hudi'], ['push', 'apache/hudi'],
      ['workflow_dispatch', 'contributor/hudi'], ['pull_request', 'contributor/hudi']]) {
      const { run, summary } = select({ event, repository, job: SPARK });
      assert.equal(run, true, event + ' ' + repository);
      assert.ok(summary.includes('every test job runs on ' + event + ' events of ' + repository), summary);
    }

    // A fork push compares the branch with where it left master, not with the tip of master, which
    // here changed hudi-common since.
    git(tmp, 'clone', '-q', upstream, fork);
    git(fork, 'config', 'uploadpack.allowFilter', 'true');
    git(fork, 'config', 'uploadpack.allowAnySHA1InWant', 'true');
    git(upstream, 'checkout', '-q', '-B', 'master', base);
    commit(upstream, 'master moves on', () => write(upstream, 'hudi-common/src/C.java', 'on master'));
    git(fork, 'checkout', '-q', '-b', 'feature', base);
    const branch = commit(fork, 'flink change', () => write(fork, 'hudi-flink-datasource/hudi-flink/src/F.java', 'changed'));
    for (const [job, runs] of [[FLINK, true], [SPARK, false]]) {
      const { run, summary } = select({ event: 'push', repository: 'contributor/hudi', sha: branch, workspace: fork, job });
      assert.equal(run, runs, job + ': ' + summary);
      assert.ok(summary.includes('changed modules: hudi-flink-datasource/hudi-flink'), summary);
    }
    // A fork branch that shares no history with master runs every job.
    git(fork, 'checkout', '-q', '--orphan', 'unrelated');
    const orphan = commit(fork, 'unrelated', () => write(fork, 'hudi-flink-datasource/hudi-flink/src/F.java', 'orphan'));
    const unrelated = select({ event: 'push', repository: 'contributor/hudi', sha: orphan, workspace: fork, job: SPARK });
    assert.equal(unrelated.run, true);
    assert.match(unrelated.summary, /the selection failed with exit status 1: no merge base/);
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

// The merge queue uploads no coverage, so it runs the tests without the JaCoCo agent; every other run keeps it.
test('test steps skip JaCoCo on merge_group only', () => {
  const raw = readFileSync(path.join(__dirname, '../../workflows/bot.yml'), 'utf8');
  assert.doesNotMatch(raw, /-Djacoco\.skip=(?!\$JACOCO_SKIP\b)/);
  assert.ok((raw.match(/-Djacoco\.skip=\$JACOCO_SKIP\b/g) || []).length > 10);
  for (const github of [queue, forkPush, upstreamPr, context({ event_name: 'schedule' })]) {
    assert.equal(interpolate(ci.workflow.env.JACOCO_SKIP, { github }), github.event_name === 'merge_group');
  }
});
test('the nightly schedule targets apache/hudi master', () => {
  assert.deepEqual(ci.workflow.true.schedule.map((entry) => typeof entry.cron), ['string']);
});
test('successive fork pushes share a cancellation group, separate branches do not', () => {
  assert.equal(cancels(forkPush), true);
  assert.equal(group(forkPush), group({ ...forkPush, sha: 'second' }));
  assert.notEqual(group(forkPush), group({ ...forkPush, ref: 'refs/heads/other' }));
});
// Unlike arrow-rs, event_name keeps manual runs apart from push runs, on forks as upstream.
test('fork manual runs neither replace nor cancel push runs', () => {
  const manual = { ...forkPush, event_name: 'workflow_dispatch' };
  assert.equal(cancels(manual), false);
  assert.notEqual(group(forkPush), group(manual));
  assert.notEqual(group(manual), group({ ...manual, ref: 'refs/heads/other' }));
  assert.notEqual(group(manual), group(forkPr));
});
test('upstream pushes and merge queue runs remain separate per commit and never cancel', () => {
  const push = upstreamPush('master');
  assert.equal(cancels(push), false);
  assert.notEqual(group(push), group({ ...push, sha: 'second' }));
  // Each queue entry has a ref of its own, which names the PR and the commit.
  assert.equal(cancels(queue), false);
  assert.notEqual(group(queue), group({
    ...queue, ref: 'refs/heads/gh-readonly-queue/master/pr-2-second', sha: 'second',
  }));
  for (const event_name of ['workflow_dispatch', 'merge_group']) {
    assert.notEqual(group(push), group({ ...push, event_name }));
  }
});
test('same-named branches from different fork PRs cannot cancel each other', () => {
  assert.equal(cancels(forkPr), true);
  assert.notEqual(group(forkPr), group({ ...forkPr, event: { pull_request: { number: 2 } } }));
});
