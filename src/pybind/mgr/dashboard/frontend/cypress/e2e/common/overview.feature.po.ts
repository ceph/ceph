import { After, DataTable, Given, Then, When } from '@badeball/cypress-cucumber-preprocessor';

import { CdHelperClass } from '../../../src/app/shared/classes/cd-helper.class';
import { HealthSnapshotMap } from '../../../src/app/shared/models/health.interface';

type SnapshotOverrides = { [K in keyof HealthSnapshotMap]?: object | number };

const SNAPSHOT_URL = '**/api/health/snapshot';
const PROMETHEUS_HOST_URL = '**/ui-api/prometheus/prometheus-api-host';
const ALERTMANAGER_HOST_URL = '**/ui-api/prometheus/alertmanager-api-host';
const ALERTS_URL = '**/api/prometheus/alertgroup*';

const HEALTHY_CLUSTER: SnapshotOverrides = {
  health: { status: 'HEALTH_OK', checks: {}, mutes: [] },
  monmap: { num_mons: 3, quorum: [0, 1, 2] },
  mgrmap: { num_active: 1, num_standbys: 1 },
  osdmap: { num_osds: 3, up: 3, in: 3 },
  num_hosts: 3,
  num_hosts_available: 3
} as SnapshotOverrides;

const healthWarning = (name: string, message: string) => ({
  status: 'HEALTH_WARN',
  checks: { [name]: { severity: 'HEALTH_WARN', summary: { message, count: 1 }, muted: false } },
  mutes: [] as string[]
});

const CLUSTER_STATES: Record<string, SnapshotOverrides> = {
  'all components are healthy': {},
  'a monitor is out of quorum': { monmap: { num_mons: 3, quorum: [0, 1] } },
  'there is no standby manager': { mgrmap: { num_active: 1, num_standbys: 0 } },
  'an OSD is down': {
    health: healthWarning('OSD_DOWN', '1 osds down'),
    osdmap: { num_osds: 3, up: 2, in: 3 }
  },
  'a host is offline': { num_hosts_available: 2 } as SnapshotOverrides,
  'all data is replicated': {
    pgmap: { num_pgs: 100, pgs_by_state: [{ state_name: 'active+clean', count: 100 }] }
  },
  'some data copies are missing': {
    health: healthWarning('PG_DEGRADED', 'Degraded data redundancy: 10 pgs undersized'),
    pgmap: {
      num_pgs: 100,
      pgs_by_state: [
        { state_name: 'active+clean', count: 90 },
        { state_name: 'active+undersized+degraded', count: 10 }
      ]
    }
  },
  'there are no OSDs': { osdmap: { num_osds: 0, up: 0, in: 0 } }
};

// Only the given fields change, the rest of the response still comes from the cluster.
function overrideSnapshot(overrides: SnapshotOverrides) {
  cy.intercept('GET', SNAPSHOT_URL, (req) => {
    req.continue((res) => {
      Object.entries({ ...HEALTHY_CLUSTER, ...overrides }).forEach(([key, value]) => {
        res.body[key] = typeof value === 'object' ? { ...res.body[key], ...value } : value;
      });
    });
  });
}

function setActiveAlerts(alerts: { name: string; severity: string }[]) {
  const body = alerts.map(({ name, severity }) => ({
    labels: { alertname: name },
    receiver: { name: 'default' },
    alerts: [
      {
        labels: { alertname: name, severity, job: 'ceph' },
        annotations: { summary: name, description: name },
        startsAt: '2026-01-01T00:00:00.000Z',
        endsAt: '',
        generatorURL: '',
        fingerprint: name,
        status: { state: 'active', silencedBy: [], inhibitedBy: [] }
      }
    ]
  }));
  cy.intercept('GET', ALERTMANAGER_HOST_URL, { body: { value: 'http://alertmanager:9093' } });
  cy.intercept('GET', ALERTS_URL, { body }).as('alerts');
}

const API_HEADERS = { Accept: CdHelperClass.cdVersionHeader('1', '0') };
// Alternates character types, as the password policy rejects sequences and repetitions
const randomSecret = () =>
  Cypress._.times(5, () =>
    ['ACEGIK', 'bdfhjl', '2468', '#%!'].map((chars) => Cypress._.sample(chars)).join('')
  ).join('');
const LIMITED_USER = { username: 'overview_e2e_user', password: randomSecret() };

function deleteLimitedUser() {
  cy.request({
    method: 'DELETE',
    url: `api/user/${LIMITED_USER.username}`,
    headers: API_HEADERS,
    failOnStatusCode: false
  });
}

const healthCard = () => cy.get('cd-overview-health-card');
const card = (title: string) => cy.contains('cd-productive-card', title);
const logsButton = () => healthCard().find('cds-icon-button[description="Check logs"]');
const alertBadge = (severity: string) =>
  card('System alerts').find(`a[href*="severity=${severity}"]`);

After({ tags: '@limited-user' }, () => {
  cy.login();
  deleteLimitedUser();
});

Given('I am logged in as a user with the {string} role', (role: string) => {
  deleteLimitedUser();
  cy.request({
    method: 'POST',
    url: 'api/user',
    headers: API_HEADERS,
    body: { ...LIMITED_USER, roles: [role], pwdUpdateRequired: false }
  });
  cy.login(LIMITED_USER.username, LIMITED_USER.password);
});

Given('the cluster health is {string}', (status: string) => {
  overrideSnapshot({ health: { status, checks: {}, mutes: [] } });
});

Given('a cluster where {string}', (state: string) => {
  expect(CLUSTER_STATES, 'known cluster states').to.have.property(state);
  overrideSnapshot(CLUSTER_STATES[state]);
});

Given('Prometheus is not configured', () => {
  cy.intercept('GET', PROMETHEUS_HOST_URL, { body: { instance: '', value: '' } });
});

Given('there are no active alerts', () => {
  setActiveAlerts([]);
});

Given('there are the following active alerts', (alerts: DataTable) => {
  setActiveAlerts(alerts.hashes() as { name: string; severity: string }[]);
});

When('I open the {string} tab of the health card', (tab: string) => {
  healthCard().contains('cds-tooltip-definition', tab).click();
});

When('I open the health incidents', () => {
  healthCard().contains('cds-tooltip-definition', 'Health incidents').click();
});

When('I open the placement group states', () => {
  healthCard().contains('button', 'See all PGs states').click();
});

When('I check the logs from the health card', () => {
  logsButton().click();
});

When('I view all alerts from the alerts card', () => {
  card('System alerts').contains('button', 'View all').click();
});

When('I open the {string} alerts', (severity: string) => {
  alertBadge(severity).click();
});

// The card shows 0 until the alerts are loaded
Then('I should see {int} alerts in total', (total: number) => {
  cy.wait('@alerts');
  card('System alerts').find('.cds--type-heading-07').should('have.text', `${total}`);
});

Then('I should see {int} {string} alerts', (count: number, severity: string) => {
  alertBadge(severity).should('contain.text', count);
});

Then('I should see the fsid of the cluster', () => {
  cy.request({
    url: 'api/health/get_cluster_fsid',
    headers: API_HEADERS
  }).then(({ body: fsid }) => {
    healthCard().find('#fsid').should('contain.text', fsid);
  });
});

Then('I should not see a way to check the logs', () => {
  logsButton().should('not.exist');
});

Then('I should see the {string} card', (title: string) => {
  card(title).should('be.visible');
});

Then('the {string} card should show {string}', (title: string, text: string) => {
  card(title).should('contain.text', text);
});

Then('the health card should show {string}', (text: string) => {
  healthCard().contains(text).should('be.visible');
});

Then('the side panel should show {string}', (text: string) => {
  cy.get('cd-side-panel').contains(text).should('be.visible');
});
