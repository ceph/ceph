Feature: Overview page
  See the state of the cluster at a glance and
  go from there to the details that need attention

  Background: Log in
    Given I am logged in

  Scenario: See the cluster at a glance
    Given I am on the "overview" page
    Then I should see the fsid of the cluster
    And I should see the "System alerts" card
    And I should see the "Storage overview" card
    And I should see the "Performance" card

  Scenario: Go to the cluster logs
    Given I am on the "overview" page
    When I check the logs from the health card
    Then I should be on the "logs" page

  @limited-user
  Scenario: Use the overview without access to the logs
    Given I am logged in as a user with the "block-manager" role
    And I am on the "overview" page
    Then I should see the fsid of the cluster
    And I should not see a way to check the logs

  Scenario: Go to the active alerts
    Given I am on the "overview" page
    When I view all alerts from the alerts card
    Then I should be on the "active alerts" page

  Scenario: Start with a cluster without alerts
    Given there are no active alerts
    And I am on the "overview" page
    Then I should see 0 alerts in total
    And the "System alerts" card should show "No active alerts"

  Scenario: Notice the alerts that need attention
    Given there are the following active alerts
      | name            | severity |
      | CephMonDown     | critical |
      | CephOSDDown     | warning  |
      | CephOSDFlapping | warning  |
    And I am on the "overview" page
    Then I should see 3 alerts in total
    And the "System alerts" card should show "Need attention"
    And I should see 1 "critical" alerts
    And I should see 2 "warning" alerts

  Scenario: Go to the critical alerts only
    Given there are the following active alerts
      | name        | severity |
      | CephMonDown | critical |
      | CephOSDDown | warning  |
    And I am on the "overview" page
    When I open the "critical" alerts
    Then I should be on the "active alerts" page
    And I should see a row with "CephMonDown"
    And I should not see a row with "CephOSDDown"

  Scenario Outline: Cluster health is <health>
    Given the cluster health is "<status>"
    And I am on the "overview" page
    Then the health card should show "<health>"
    And the health card should show "<message>"

    Examples:
      | status      | health   | message                                                 |
      | HEALTH_OK   | Healthy  | All core services are running normally                  |
      | HEALTH_WARN | Warning  | There are active alerts and unresolved health warnings. |
      | HEALTH_ERR  | Critical | There are active alerts and unresolved health warnings. |

  Scenario Outline: Systems tab when <state>
    Given a cluster where "<state>"
    And I am on the "overview" page
    When I open the "Systems" tab of the health card
    Then the health card should show "<message>"

    Examples:
      | state                       | message                                                         |
      | all components are healthy  | All cluster components are operating normally.                  |
      | a monitor is out of quorum  | Some cluster components are degraded and may require attention. |
      | there is no standby manager | Some cluster components are degraded and may require attention. |
      | an OSD is down              | Some cluster components are degraded and may require attention. |
      | a host is offline           | Some cluster components are degraded and may require attention. |

  Scenario: Look into the health incidents
    Given a cluster where "an OSD is down"
    And I am on the "overview" page
    When I open the health incidents
    Then the side panel should show "Health incidents (1)"
    And the side panel should show "OSD_DOWN"
    And the side panel should show "1 osds down"

  Scenario: Data is safe on a healthy cluster
    Given a cluster where "all data is replicated"
    And I am on the "overview" page
    When I open the "Data resiliency" tab of the health card
    Then the health card should show "Data is fully replicated and available."

  Scenario: Look into the placement group states
    Given a cluster where "some data copies are missing"
    And I am on the "overview" page
    When I open the "Data resiliency" tab of the health card
    Then the health card should show "Restoring data redundancy"
    When I open the placement group states
    Then the side panel should show "active+undersized+degraded"

  Scenario: Start with a cluster without storage
    Given a cluster where "there are no OSDs"
    And I am on the "overview" page
    Then the "Storage overview" card should show "Storage is not configured yet"
    And the "Performance" card should show "You must have storage configured"

  Scenario: Use the dashboard without Prometheus
    Given Prometheus is not configured
    And I am on the "overview" page
    Then the "Performance" card should show "You must have Prometheus configured"
