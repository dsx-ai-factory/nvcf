@upgrade @existing-install
Feature: Read-only upgrade preflight against a prepared installation
  Background:
    Given these environment variables are set:
      | name                    |
      | NVCF_CLI                |
      | PREFLIGHT_RELEASE_DIR   |
      | PREFLIGHT_RULES         |
      | CONTROL_KUBECONFIG      |
      | COMPUTE_KUBECONFIG      |
      | CLUSTER_NAME            |
      | REGISTRATION_VALUES_DIR |
      | HELMFILE_ENV            |

  Scenario: A rules index needs the upgrade receipt to choose a starting release
    When I successfully run command:
      """
      /bin/sh -eu -c '
      samples="$REPO_ROOT/docs/overview/samples/scripts"
      bundle="$PREFLIGHT_INDEX_DIR"
      mkdir "$bundle/upgrade-preflight"
      cp "$PREFLIGHT_RELEASE_DIR/manifest.json" "$bundle/"
      cp "$samples/upgrade-preflight-index-1.1.1.yaml" "$bundle/upgrade-preflight.yaml"
      cp "$samples/upgrade-preflight-1.0.4-to-1.1.1.yaml" "$bundle/upgrade-preflight/from-1.0.4.yaml"
      cp "$samples/upgrade-preflight-1.1.0-to-1.1.1.yaml" "$bundle/upgrade-preflight/from-1.1.0.yaml"
      '
      """
    When I run command:
      """
      env CONTROL_KUBECONFIG="${PREFLIGHT_INDEX_DIR}/absent.conf" "${NVCF_CLI}" self-hosted upgrade preflight --release-dir "${PREFLIGHT_INDEX_DIR}" --non-interactive --json
      """
    Then the command exit code should be 4
    And the command output should contain "installed-version"
    And the command output should contain "upgrade receipt"
    And the command output should contain "unknown"
    And the command output should not contain "migration-ledger-clean"
    And the command output should not contain "from-"

  Scenario: Incomplete rules stop preflight before it reads the upgrade receipt
    When I successfully run command:
      """
      /bin/sh -eu -c '
      bundle="$PREFLIGHT_INDEX_DIR/incomplete"
      mkdir "$bundle"
      cp "$PREFLIGHT_RELEASE_DIR/manifest.json" "$bundle/"
      printf "schema_version: 1\ntarget: %s\n" "$(jq -r .version "$bundle/manifest.json")" > "$bundle/upgrade-preflight.yaml"
      '
      """
    When I run command:
      """
      env CONTROL_KUBECONFIG="${PREFLIGHT_INDEX_DIR}/absent.conf" "${NVCF_CLI}" self-hosted upgrade preflight --release-dir "${PREFLIGHT_INDEX_DIR}/incomplete" --non-interactive --json
      """
    Then the command exit code should be 1
    And the command output should contain "rule_version, target and guide are required"
    And the command output should not contain "upgrade receipt"
    And the command output should not contain "check_completed"

  Scenario: An invalid report path identifies the requested file before checks run
    When I run command:
      """
      "${NVCF_CLI}" self-hosted upgrade preflight --release-dir "${PREFLIGHT_RELEASE_DIR}" --rules "${PREFLIGHT_RULES}" --report "${PREFLIGHT_RELEASE_DIR}/missing-directory/report.json" --non-interactive --json
      """
    Then the command exit code should be 1
    And the command output should contain "--report"
    And the command output should contain "missing-directory/report.json"
    And the command output should not contain ".preflight-"
    And the command output should not contain "check_completed"

  Scenario: No administrator password leaves only the ledger unknown
    When I run command:
      """
      "${NVCF_CLI}" self-hosted upgrade preflight --release-dir "${PREFLIGHT_RELEASE_DIR}" --rules "${PREFLIGHT_RULES}" --non-interactive --json
      """
    Then the command exit code should be 4
    And the command output should have exactly "1" distinct matches of "status\x22:\x22unknown\x22.*\x22id\x22:\x22migration-ledger-clean\x22"
    And the command output should have exactly "2" distinct matches of "status\x22:\x22satisfied\x22.*\x22id\x22:\x22(installed-version|registration-file)\x22"
    And the command output should contain "--cassandra-password-stdin"
    And the command output should contain "https://docs.nvidia.com/nvcf/dev/release-notes/"
    And the command output should have exactly "1" distinct matches of "unknownCount\x22:1[,}]"

  Scenario: Missing backups take priority over the unknown ledger
    When I run command:
      """
      "${NVCF_CLI}" self-hosted upgrade preflight --release-dir "${PREFLIGHT_RELEASE_DIR}" --rules "${PREFLIGHT_RULES}" --non-interactive --phase window --backup-dir "${PREFLIGHT_RELEASE_DIR}/missing-backup" --plain
      """
    Then the command exit code should be 2
    And the command output should contain "backups-present"
    And the command output should contain "nats-drained"
    And the command output should contain "missing in the backup directory"
