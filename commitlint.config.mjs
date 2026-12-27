// Commit subject rules (AGENTS.md "Commit messages", CONTRIBUTING.md): Conventional Commits with a
// mandatory scope from a closed list, letter case as config-conventional, at most 100 characters
// (config-conventional's own default, stated here so an upstream change cannot move it).
// Run by .github/workflows/commitlint.yml; locally:
//   npx --yes -p @commitlint/cli@21.2.3 -p @commitlint/config-conventional@21.2.3 commitlint --from origin/main
export default {
  extends: ['@commitlint/config-conventional'],
  rules: {
    'type-enum': [2, 'always', ['feat', 'fix', 'docs', 'test', 'refactor', 'perf', 'build', 'ci']],
    'scope-empty': [2, 'never'],
    'scope-enum': [2, 'always', [
      // Modules, without their tandem- prefix.
      'core', 'jdbc', 'kafka', 'cloudevents', 'admin', 'micrometer', 'tracing-otel', 'rabbitmq',
      'spring-producer', 'spring-relay', 'spring-modulith', 'test', 'bom', 'cli', 'relay', 'sample', 'sample-spring', 'sample-modulith',
      'sample-jpa', 'benchmark', 'coverage',
      // The write-side SDKs (sdks/), one per language.
      'sdk-go',
      // The inbox (inbox/): the whole, then its modules without their tandem- prefix.
      'inbox', 'inbox-core', 'inbox-jdbc', 'inbox-kafka', 'inbox-test', 'inbox-spring', 'inbox-spring-kafka',
      'inbox-micrometer', 'inbox-tracing-otel', 'inbox-admin', 'inbox-bom', 'inbox-admin-server', 'inbox-cli',
      'inbox-sample', 'inbox-sample-spring', 'inbox-benchmark',
      // What lives outside a module.
      'schema', 'site', 'guide', 'deps', 'repo',
    ]],
    'header-max-length': [2, 'always', 100],
    // The rules are about the subject: config-conventional's limit on the other lines does not apply.
    'body-max-line-length': [0],
    'footer-max-line-length': [0],
  },
  // A squash merge adds " (#NN)" to the pull request title, which the workflow has already checked
  // as a title; checking it again here would count the suffix against the length limit. The subjects
  // written before the rule (plain imperative sentences) are never in a checked range.
  ignores: [(message) => /\(#\d+\)$/.test(message.split('\n')[0])],
};
