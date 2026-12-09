import { execFileSync } from "node:child_process";

// Fleet runtime paths that protect jobs, data custody, or host isolation.
const rules = [
  ["job ownership and concurrency", [
    /^v7\/(?:core|dev|plan|runtime|worker|wsl)\//,
    /^internal\/myce\/(?:cancellation|engine|memory_.*(?:queue|stop)|preempt|priority_preemption|queue|schedule|shared_queue|worker)/,
  ]],
  ["customer work and recovery", [
    /^v7\/(?:cutover|files|store|localfs)\//,
    /^v7\/(?:env\/(?:env|retention)|contract\/paths)\.go$/,
    /^v7\/(?:api\/(?:deliver|destinations)|client\/files|install\/personal[^/]*)\./,
    /^clients\/python\/src\/mycelium\/checkpoint\./,
    /^internal\/myce\/(?:checkpoint|deliver|file_|history_retention|jobfiles|log_retention|scratch_retention|storage|recovery|shared_input_recovery)/,
  ]],
  ["security and host control", [
    /^v7\/(?:confine|winaccount)\//,
    /^v7\/(?:api\/(?:handler|routes|machines)|cli\/admin|install\/(?:install|join|macos_identity|release))\./,
    /^v7\/cmd\/(?:reexec|platform|qualify)_/,
    /^internal\/(?:cli\/(?:install|cancel)|myce\/(?:client_authority|fleet_install|install|local_secrets|machine_install|onboarding_storage|privacy|uninstall))/,
    /^(?:deploy\/|scripts\/v7-deploy\.py$|\.github\/CODEOWNERS$)/,
  ]],
];

export function reviewReasons(paths, labels = []) {
  const production = paths.filter(path =>
    !/\.(?:md|txt)$|(?:^|\/)(?:tests?|testdata|fixtures)\/|(?:\.test\.|_test\.|\/test_)/i.test(path) ||
    /^v7\/cutover\/.*\.go\.txt$/.test(path));
  const reasons = rules.filter(([, patterns]) => production.some(path => patterns.some(pattern => pattern.test(path))))
    .map(([reason]) => reason);
  if (labels.includes("risk:review")) reasons.push("risk:review label");
  return reasons;
}

const repo = "1kuna/mycelium";
const shaPattern = /^[a-f0-9]{40}$/;
const prPattern = /^https:\/\/github\.com\/1kuna\/mycelium\/pull\/(\d+)$/i;
const command = (file, args) => execFileSync(file, args, {
  encoding: "utf8", maxBuffer: 16 * 1024 * 1024, env: { ...process.env, GIT_NO_REPLACE_OBJECTS: "1" },
}).trim();

function run(operation, project, pr, head, reviewedHead) {
  const number = prPattern.exec(pr)?.[1];
  if (!number || !shaPattern.test(head)) throw new Error("Expected a Mycelium PR URL and a full head SHA");
  const git = (...args) => command("git", ["-C", project, ...args]);
  const gh = (...args) => command("gh", args);
  const endpoint = `repos/${repo}/pulls/${number}`;
  const prState = () => JSON.parse(gh("api", endpoint, "--jq",
    "{head: .head.sha, branch: .base.ref, state: .state, draft: .draft, merged: .merged, merge: .merge_commit_sha, labels: [.labels[].name]}"));
  const target = prState();
  if (target.branch !== "main" || target.head !== head) throw new Error("The PR changed head or base");
  if (operation === "merge" && target.merged && shaPattern.test(target.merge)) return target.merge;
  if (operation !== "classify" && (target.state !== "open" || target.draft)) {
    throw new Error("Expected an open, ready Mycelium PR");
  }
  const main = git("ls-remote", "--exit-code", "origin", "refs/heads/main").split("\t")[0];
  if (!shaPattern.test(main)) throw new Error("Could not resolve main");
  git("fetch", "--quiet", "--no-tags", "--no-recurse-submodules", "--no-write-fetch-head", "origin", main, head);
  const base = git("merge-base", main, head);
  const paths = git("diff", "--name-only", "--no-renames", "-z", base, head, "--").split("\0");
  const reasons = reviewReasons(paths, target.labels);
  if (operation === "classify") return reasons;
  if (operation !== "merge") throw new Error("Expected classify or merge");
  if (reasons.length && reviewedHead !== head) throw new Error(`Independent review required: ${reasons.join(", ")}`);
  // GitHub enforces any required checks and rejects a moved head atomically.
  const merge = gh("api", "--method", "PUT", `${endpoint}/merge`,
    "-f", `sha=${head}`, "-f", "merge_method=merge", "--jq", "select(.merged).sha");
  if (!shaPattern.test(merge)) throw new Error("GitHub did not merge the checked head");
  return merge;
}

if (process.argv[1] === "--pr-loop-ship") {
  console.log(JSON.stringify(run(...process.argv.slice(2))));
}
