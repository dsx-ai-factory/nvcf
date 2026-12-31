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
      | text                         |
      | Required upgrade stop: 1.0.4 |
      | requires the 1.0.4 baseline  |
      | Completion checks (pending)  |
      | Upgrade 1.0.1 to 1.0.4       |
      | Upgrade 1.0.4 to 1.1.1       |

  Scenario: Display a Markdown procedure for the maintenance window
    When I successfully run command:
      """
      "${NVCF_CLI}" self-hosted upgrade plan --from 1.1.0 --to 1.1.1 --output markdown
      """
    Then the command output should contain "# Upgrade plan"
    And the command output should contain "choose-your-upgrade-path"
    And the command output should contain "Completion checks (pending)"

  Scenario: Use a local copy of the reviewed catalog
    When I successfully run command:
      """
      "${NVCF_CLI}" self-hosted upgrade plan --from 1.0.4 --to 1.1.1 --catalog "${REPO_ROOT}"
      """
    Then the command output should contain "Catalog override"
    And the command output should contain "Stack update order"
