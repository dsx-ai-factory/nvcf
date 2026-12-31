@upgrade
Feature: Plan a self-hosted upgrade offline
  Background:
    Given these environment variables are set:
      | name     |
      | NVCF_CLI |

  Scenario Outline: Select a route without a cluster or credentials
    When I run command:
      """
      "${NVCF_CLI}" self-hosted upgrade plan --from <from> --to <to> --output json
      """
    Then the command exit code should be <code>
    And the command output should contain all:
      | text                |
      | "status":"<status>" |
      | catalog_version     |
      | sha256:             |
      | <detail>            |

    Examples:
      | from    | to    | code | status        | detail                 |
      | 1.0.4   | 1.1.1 | 0    | planned       | pending                |
      | 1.1.1   | 1.1.1 | 0    | no-change     | No upgrade             |
      | 1.0.4   | 1.1.0 | 7    | no-path       | No declared            |
      | 1.1.1   | 1.0.4 | 6    | invalid-input | precedes               |
      | unknown | 1.1.1 | 6    | invalid-input | newer nvcf-cli         |

  Scenario: Show the required 1.0.4 stop before continuing to 1.1.1
    When I successfully run command:
      """
      "${NVCF_CLI}" self-hosted upgrade plan --from 1.0.1 --to 1.1.1
      """
    Then the command output should contain all:
      | text                                      |
      | 1.0.1 -> [STOP] 1.0.4 -> 1.1.1            |
      | Required upgrade stops: 1                 |
      | Transition 1 of 2: Upgrade 1.0.1 to 1.0.4 |
      | [STOP] Required upgrade stop: 1.0.4       |
      | requires the 1.0.4 baseline               |
      | Complete these checks before Transition 2 |
      | Completion checks (pending)               |
      | [PENDING]                                 |
      | Transition 2 of 2: Upgrade 1.0.4 to 1.1.1 |
    And the command output should contain "Procedure: https://docs.nvidia.com/nvcf/release-notes/1-0-2-to-1-0-4-upgrade"
    And the command output should contain "Procedure: https://docs.nvidia.com/nvcf/release-notes/1-0-4-to-1-1-1-upgrade#choose-your-upgrade-path"

  Scenario: Show a direct route without a stop
    When I successfully run command:
      """
      "${NVCF_CLI}" self-hosted upgrade plan --from 1.0.4 --to 1.1.1 --output text
      """
    Then the command output should contain "1.0.4 -> 1.1.1"
    And the command output should contain "Required upgrade stops: 0"
    And the command output should not contain "[STOP]"

  Scenario: Do not suggest a procedure for a blocked route
    When I run command:
      """
      "${NVCF_CLI}" self-hosted upgrade plan --from 1.0.4 --to 1.1.0 --output text
      """
    Then the command exit code should be 7
    And the command output should contain "Status: no-path"
    And the command output should not contain "Procedure:"
    And the command output should not contain " -> "
    And the command output should not contain "[STOP]"

  Scenario: Display a Markdown procedure for the maintenance window
    When I successfully run command:
      """
      "${NVCF_CLI}" self-hosted upgrade plan --from 1.1.0 --to 1.1.1 --output markdown
      """
    Then the command output should contain "# Upgrade plan"
    And the command output should contain "Transition 1 of 1: Upgrade 1.1.0 to 1.1.1"
    And the command output should contain "](https://docs.nvidia.com/nvcf/release-notes/1-1-0-to-1-1-1-upgrade#choose-your-upgrade-path)"
    And the command output should contain "Completion checks (pending)"

  Scenario: Use a local copy of the reviewed catalog
    When I successfully run command:
      """
      "${NVCF_CLI}" self-hosted upgrade plan --from 1.0.4 --to 1.1.1 --catalog "${REPO_ROOT}"
      """
    Then the command output should contain "Catalog override"
    And the command output should contain "Stack update order"
