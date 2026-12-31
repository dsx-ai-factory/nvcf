@upgrade @browser
Feature: Review an upgrade plan in the browser
  Background:
    Given these environment variables are set:
      | name                     |
      | NVCF_UPGRADE_PLANNER_URL |
      | NVCF_CLI                 |
      | BDD_PLAN_DIR             |

  Scenario: Keep the required stop visible after closing the first transition
    When I successfully run command:
      """
      node tests/bdd/scripts/upgrade-planner.cjs --from 1.0.1 --to 1.1.1 --collapse-first --download
      """
    Then the command output should contain all:
      | text                                                                            |
      | Path: 1.0.1 -> 1.0.4 -> 1.1.1                                                   |
      | Sections: Transition 1 / Required upgrade stop at 1.0.4 / Transition 2          |
      | Initially open: true, false                                                     |
      | After Enter: false, false                                                       |
      | Complete these checks before Transition 2.                                      |
      | The 1.1.1 procedure for the 1.0 series requires the 1.0.4 baseline.             |
      | PENDING Verify the existing function response, secret access and queue progress |
      | nvcf-cli self-hosted upgrade plan --from 1.0.1 --to 1.1.1                       |
    And the command output should not contain "Prerequisites"
    And I successfully run command:
      """
      bash -euc '
        cd "$BDD_PLAN_DIR"
        export HOME="$BDD_PLAN_DIR"
        "$NVCF_CLI" self-hosted upgrade plan --from 1.0.1 --to 1.1.1 --output markdown > cli.md
        cmp cli.md upgrade-plan.md
        "$NVCF_CLI" self-hosted upgrade plan --from 1.0.1 --to 1.1.1 --output json > cli.json
        jq -es "length == 2 and .[0] == .[1]" cli.json upgrade-plan.json
      '
      """

  Scenario: Review a direct upgrade without an intermediate stop
    When I successfully run command "node tests/bdd/scripts/upgrade-planner.cjs --from 1.0.4 --to 1.1.1"
    Then the command output should contain "Path: 1.0.4 -> 1.1.1"
    And the command output should contain "0 required upgrade stops"
    And the command output should not contain "Required upgrade stop at"
    And the command output should not contain "Transition 2"

  Scenario Outline: Do not show transitions when there is no upgrade to perform
    When I successfully run command "node tests/bdd/scripts/upgrade-planner.cjs --from <from> --to <to>"
    Then the command output should contain "<status>"
    And the command output should not contain "Path:"
    And the command output should not contain "Transition 1"

    Examples:
      | from  | to    | status        |
      | 1.0.4 | 1.1.0 | no-path       |
      | 1.1.1 | 1.1.1 | no-change     |
      | 1.1.1 | 1.0.4 | invalid-input |
