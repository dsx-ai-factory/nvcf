@openbao-replicas-compat @render-only
Feature: Render an OpenBao replica count without the non-HA opt-in
  As a self-managed NVCF operator upgrading an existing environment,
  I want openbao.server.ha.replicas to be ignored under highAvailability.mode none
  unless openbao.applyReplicasInNonHA is true,
  so that an environment that already carries the value keeps its three-pod OpenBao.

  # Render-level check. The shell wiring matrix in
  # deploy/stacks/self-managed/tests covers the value forwarding rules; this
  # feature proves the rendered StatefulSet. It needs no cluster.

  Background:
    Given these environment variables are set:
      | name            |
      | NGC_API_KEY     |
      | SAMPLE_NGC_ORG  |
      | SAMPLE_NGC_TEAM |
      | REPO_ROOT       |
    And Helm is authenticated to OCI registry "nvcr.io" using the current NGC API key
    And I prepare Helmfile environment "local-bdd-openbao-compat" for stack "self-managed" from fixture "tests/bdd/fixtures/self-managed-local-bdd.yaml" with values:
      | global.imagePullSecrets[0].name | nvcr-pull-secret                     |
      | global.helm.sources.repository  | ${SAMPLE_NGC_ORG}/${SAMPLE_NGC_TEAM} |
      | global.image.repository         | ${SAMPLE_NGC_ORG}/${SAMPLE_NGC_TEAM} |
    And I set yaml file "deploy/stacks/self-managed/environments/local-bdd-openbao-compat.yaml" key "openbao.server.ha.replicas" to:
      """
      1
      """
    And I prepare self-managed secrets file "deploy/stacks/self-managed/secrets/local-bdd-openbao-compat-secrets.yaml" from template "deploy/stacks/self-managed/secrets/secrets.yaml.template" using the current NGC registry credential

  Scenario: Replicas without the opt-in keep the chart default of three
    When I successfully run command:
      """
      make -C deploy/stacks/self-managed template HELMFILE_ENV=local-bdd-openbao-compat OUTPUT_DIR=${REPO_ROOT}/tests/bdd/out/openbao-replicas-compat
      """
    When I successfully run command:
      """
      /bin/bash -c 'find tests/bdd/out/openbao-replicas-compat -type f -name "*.yaml" -exec awk "/^---/{k=0;n=0} /^kind: StatefulSet/{k=1} /^  name: openbao/{n=1} k&&n&&/^  replicas:/{print \"openbao-server-replicas=\" \$2; exit}" {} +'
      """
    Then the command output should contain "openbao-server-replicas=3"
    And the command output should not contain "openbao-server-replicas=1"
