@ncp-local @single-cluster @helmfile @openbao-one-member @requires-openbao-init-fix
Feature: Install a local single-cluster NVCF stack with one OpenBao server
  As a self-managed NVCF operator,
  I want a non-HA install with openbao.applyReplicasInNonHA and one server replica,
  so that OpenBao initializes and unseals as a one-member cluster.

  # Prerequisite, not covered by the shared single-cluster suite: every
  # published OpenBao wrapper chart waits for three pods in its initialization
  # hook, so this scenario can only pass once the stack pins a wrapper chart
  # release that sizes the hook from the StatefulSet replica count. The live
  # entry point TestSingleClusterOpenBaoOneMember therefore skips unless
  # BDD_OPENBAO_INIT_FIX is set. Set it only against such a pin.
  #
  # The shared fixture sets openbao.injector.replicas, which is the injector.
  # This feature sets the server count itself and leaves the fixture untouched.
  #
  # Raft membership needs an authenticated bao call. The harness has no step
  # that passes a token without placing it in argv, so membership is not read
  # here. The smallest safe addition would be a sensitive-stdin command step
  # for a token read from the cluster. Until then the checks below combine the
  # StatefulSet size, the absent pods, the completed init Job and the status
  # of the running server.

  Background:
    Given these environment variables are set:
      | name            |
      | NGC_API_KEY     |
      | SAMPLE_NGC_ORG  |
      | SAMPLE_NGC_TEAM |
    And I prepare Helmfile environment "local-bdd-openbao-one" for stack "self-managed" from fixture "tests/bdd/fixtures/self-managed-local-bdd.yaml" with values:
      | global.imagePullSecrets[0].name | nvcr-pull-secret                     |
      | global.helm.sources.repository  | ${SAMPLE_NGC_ORG}/${SAMPLE_NGC_TEAM} |
      | global.image.repository         | ${SAMPLE_NGC_ORG}/${SAMPLE_NGC_TEAM} |
    # Typed edits: replicas stays an integer and the opt-in a boolean.
    And I set yaml file "deploy/stacks/self-managed/environments/local-bdd-openbao-one.yaml" key "openbao.enabled" to:
      """
      true
      """
    And I set yaml file "deploy/stacks/self-managed/environments/local-bdd-openbao-one.yaml" key "openbao.applyReplicasInNonHA" to:
      """
      true
      """
    And I set yaml file "deploy/stacks/self-managed/environments/local-bdd-openbao-one.yaml" key "openbao.server.ha.replicas" to:
      """
      1
      """
    And I prepare self-managed secrets file "deploy/stacks/self-managed/secrets/local-bdd-openbao-one-secrets.yaml" from template "deploy/stacks/self-managed/secrets/secrets.yaml.template" using the current NGC registry credential
    # Conflict precheck: ncp-local-cp's k3d serverlb claims host ports the
    # single-cluster topology needs. Run
    # `make -C tools/ncp-local-cluster destroy-multicluster` if this fails.
    And I run command "k3d cluster get ncp-local-cp"
    And the command exit code should be 1
    And a single-cluster ncp-local cluster is running
    And the "nvcr-pull-secret" image pull secret exists in namespaces:
      | cassandra-system |
      | nats-system      |
      | nvcf             |
      | api-keys         |
      | ess              |
      | sis              |
      | vault-system     |
      | nvca-operator    |
      | cert-manager     |

  Scenario: Operator installs a non-HA control plane with one OpenBao server replica
    Then yaml file "deploy/stacks/self-managed/environments/local-bdd-openbao-one.yaml" key "openbao" should contain:
      """
      enabled: true
      applyReplicasInNonHA: true
      server:
        ha:
          replicas: 1
      """

    When I successfully run command "make -C deploy/stacks/self-managed install HELMFILE_ENV=local-bdd-openbao-one"

    Then these Helm releases should be deployed using context "k3d-ncp-local":
      | name           | namespace    |
      | openbao-server | vault-system |
    And these Kubernetes workloads should complete rollout using context "k3d-ncp-local" within "10m":
      | kind        | name           | namespace    |
      | StatefulSet | openbao-server | vault-system |
    And Kubernetes resource "statefulset/openbao-server" in namespace "vault-system" using context "k3d-ncp-local" should contain:
      """
      spec:
        replicas: 1
      status:
        readyReplicas: 1
      """
    # The wrapper's initialization Job has no delete policy, so it remains
    # after a successful post-install hook and records its completion.
    And Kubernetes resource "job/openbao-server-initialize-cluster" in namespace "vault-system" using context "k3d-ncp-local" should contain:
      """
      status:
        succeeded: 1
      """
    # Nothing waits for a second or third pod: they do not exist.
    And these Kubernetes resources should not exist in namespace "vault-system" using context "k3d-ncp-local":
      | kind | name             |
      | pod  | openbao-server-1 |
      | pod  | openbao-server-2 |

    # A Ready pod is not enough because readiness accepts a sealed server.
    # bao status exits 2 when sealed. It prints no token or key.
    When I run command "kubectl --context k3d-ncp-local exec -n vault-system openbao-server-0 -- bao status -format=json"
    Then the command exit code should be 0
    And the command output should contain all:
      | text                 |
      | "initialized": true  |
      | "sealed": false      |
